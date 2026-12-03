from contextlib import asynccontextmanager
from datetime import datetime, timezone
import json
import threading
import time
from typing import Annotated, Literal
from uuid import uuid4

from cassandra import ConsistencyLevel, DriverException
from confluent_kafka import Consumer, TopicPartition
from fastapi.responses import JSONResponse
from fastapi import Body, FastAPI, HTTPException, Query
import httpx
from pydantic import BaseModel, ConfigDict, Field

from warehouse import config
from warehouse.avro import AvroCodec
from warehouse.db import connect_with_retry
from warehouse.kafka import producer, publish, observer, lag


class OrderLine(BaseModel):
    product_id: str
    zone_id: str
    quantity: int


class Event(BaseModel):
    model_config = ConfigDict(extra="forbid")
    event_id: str = Field(default_factory=lambda: str(uuid4()), description="Keep this UUID when retrying")
    warehouse_id: str = "WH-001"
    event_type: Literal["PRODUCT_RECEIVED", "PRODUCT_SHIPPED", "PRODUCT_MOVED", "PRODUCT_RESERVED",
                        "PRODUCT_RELEASED", "INVENTORY_COUNTED", "ORDER_CREATED", "ORDER_COMPLETED"]
    timestamp: str = Field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    product_id: str | None = None
    zone_id: str | None = None
    from_zone_id: str | None = None
    to_zone_id: str | None = None
    order_id: str | None = None
    quantity: int | None = None
    counted_quantity: int | None = None
    items: list[OrderLine] = Field(default_factory=list)
    supplier_id: str | None = None


EXAMPLES = {
    "receive": {"summary": "1. Receive 100 items", "value": {"event_type": "PRODUCT_RECEIVED", "product_id": "SKU-001", "zone_id": "ZONE-A", "quantity": 100}},
    "reserve": {"summary": "2. Reserve 30 items", "value": {"event_type": "PRODUCT_RESERVED", "product_id": "SKU-001", "zone_id": "ZONE-A", "quantity": 30}},
    "move": {"summary": "3. Move 20 items", "value": {"event_type": "PRODUCT_MOVED", "product_id": "SKU-001", "from_zone_id": "ZONE-A", "to_zone_id": "ZONE-B", "quantity": 20}},
    "ship": {"summary": "4. Ship 10 items", "value": {"event_type": "PRODUCT_SHIPPED", "product_id": "SKU-001", "zone_id": "ZONE-A", "quantity": 10}},
    "create_order": {"summary": "5. Create order and reserve 15", "value": {"event_type": "ORDER_CREATED", "order_id": "ORD-001", "items": [{"product_id": "SKU-001", "zone_id": "ZONE-A", "quantity": 15}]}},
    "complete_order": {"summary": "6. Ship reserved order items", "value": {"event_type": "ORDER_COMPLETED", "order_id": "ORD-001"}},
    "release": {"summary": "Release 5 unassigned reserved items", "value": {"event_type": "PRODUCT_RELEASED", "product_id": "SKU-001", "zone_id": "ZONE-A", "quantity": 5}},
    "count": {"summary": "Count available stock", "value": {"event_type": "INVENTORY_COUNTED", "product_id": "SKU-001", "zone_id": "ZONE-A", "counted_quantity": 40}},
    "invalid": {"summary": "DLQ: negative quantity", "value": {"event_type": "PRODUCT_SHIPPED", "product_id": "SKU-001", "zone_id": "ZONE-A", "quantity": -5}},
    "v2": {"summary": "Avro V2 with supplier", "value": {"event_type": "PRODUCT_RECEIVED", "product_id": "SKU-V2", "zone_id": "ZONE-A", "quantity": 50, "supplier_id": "SUP-001"}},
}
store = codec = kafka_producer = monitor = None
producer_lock = threading.Lock()
monitor_lock = threading.Lock()


@asynccontextmanager
async def lifespan(app):
    global store, codec, kafka_producer, monitor
    store = connect_with_retry()
    codec = AvroCodec()
    codec.load_ids()
    kafka_producer = producer()
    monitor = observer()
    yield
    kafka_producer.flush(5)
    monitor.close()
    store.close()
    codec.client.close()


app = FastAPI(title="Smart Warehouse WMS", version="1.0.0", lifespan=lifespan,
              description="Publish events and inspect Cassandra projections. 202 means Kafka accepted the event; poll its status next.")


@app.exception_handler(DriverException)
async def cassandra_error(request, exc):
    return JSONResponse(status_code=503, content={"detail": "Cassandra quorum is unavailable", "error": str(exc)})


@app.get("/health", tags=["Status"])
def health():
    try:
        store.health()
        with monitor_lock:
            monitor.get_watermark_offsets(TopicPartition(config.TOPIC, 0), timeout=3, cached=False)
        return {"status": "ok"}
    except Exception as exc:
        return JSONResponse(status_code=503, content={"status": "unavailable", "detail": str(exc)})


@app.post("/events", status_code=202, tags=["Events"])
def send_event(event: Annotated[Event, Body(openapi_examples=EXAMPLES)],
               schema_version: Annotated[int, Query(ge=1, le=2)] = 2):
    if schema_version == 1 and event.supplier_id is not None:
        raise HTTPException(422, "V1 has no supplier_id; choose schema_version=2")
    try:
        with producer_lock:
            raw = codec.encode(event.model_dump(), schema_version)
            meta = publish(kafka_producer, config.TOPIC, event.warehouse_id, raw)
    except Exception as exc:
        raise HTTPException(503, f"Publication not confirmed; retry with SAME event_id: {exc}") from exc
    return {"event_id": event.event_id, "event": event.model_dump(), "schema_version": schema_version,
            "schema_id": codec.ids[schema_version], "status": "ACCEPTED", **meta}


@app.get("/events/{event_id}", tags=["Events"])
def event_status(event_id: str, warehouse_id: str = "WH-001"):
    result = store.processed(warehouse_id, event_id)
    if result is None:
        raise HTTPException(404, "Not processed yet, or event_id is unknown")
    return result


def stable_read(warehouse_id, read):
    # BATCH has no cross-partition read isolation. The API checks the durable gate
    # before and after the read; it returns 503 rather than showing a partial projection.
    for _ in range(10):
        before = store.execute("SELECT revision,pending_token FROM processing_state WHERE warehouse_id=?",
                               (warehouse_id,)).one()
        if before and before["pending_token"]:
            time.sleep(.05)
            continue
        result = read()
        after = store.execute("SELECT revision,pending_token FROM processing_state WHERE warehouse_id=?",
                              (warehouse_id,)).one()
        if before == after and not (after and after["pending_token"]):
            return result
    raise HTTPException(503, "Warehouse state is being updated; retry the read")


@app.get("/inventory/products/{product_id}", tags=["Inventory"])
def product_inventory(product_id: str, warehouse_id: str = "WH-001"):
    def read():
        rows = list(store.execute("SELECT * FROM inventory_by_product_zone WHERE warehouse_id=? AND product_id=?",
                                  (warehouse_id, product_id)))
        total = store.execute("SELECT * FROM inventory_by_product WHERE warehouse_id=? AND product_id=?",
                              (warehouse_id, product_id)).one()
        return {"zones": rows, "total": total}
    return stable_read(warehouse_id, read)


@app.get("/inventory/products/{product_id}/zones/{zone_id}", tags=["Inventory"])
def product_zone(product_id: str, zone_id: str, warehouse_id: str = "WH-001"):
    return stable_read(warehouse_id, lambda: store.execute(
        "SELECT * FROM inventory_by_product_zone WHERE warehouse_id=? AND product_id=? AND zone_id=?",
        (warehouse_id, product_id, zone_id)).one())


@app.get("/inventory/zones/{zone_id}", tags=["Inventory"])
def zone_inventory(zone_id: str, warehouse_id: str = "WH-001"):
    return stable_read(warehouse_id, lambda: list(store.execute(
        "SELECT * FROM inventory_by_zone WHERE warehouse_id=? AND zone_id=?", (warehouse_id, zone_id))))


@app.get("/zones", tags=["Inventory"])
def zones():
    return [{"zone_id": zone_id, "capacity": capacity} for zone_id, capacity in config.DEFAULT_ZONES.items()]


@app.get("/orders/{order_id}", tags=["Orders"])
def get_order(order_id: str, warehouse_id: str = "WH-001"):
    def read():
        value = store.execute("SELECT * FROM orders_by_id WHERE warehouse_id=? AND order_id=?",
                              (warehouse_id, order_id)).one()
        if not value:
            raise HTTPException(404, "Order not found")
        value["items"] = json.loads(value.pop("items_json"))
        value["holds"] = json.loads(value.pop("holds_json"))
        return value
    return stable_read(warehouse_id, read)


@app.get("/history", tags=["Events"])
def history(day: str = Query(default_factory=lambda: datetime.now(timezone.utc).date().isoformat()),
            warehouse_id: str = "WH-001", limit: int = Query(30, ge=1, le=200)):
    rows = list(store.execute("SELECT * FROM event_history WHERE warehouse_id=? AND event_day=? LIMIT ?",
                              (warehouse_id, day, limit)))
    for item in rows:
        item["event_day"] = str(item["event_day"])
        item["original_event"] = json.loads(item.pop("original_json"))
    return rows


@app.get("/dlq", tags=["Diagnostics"])
def dlq(limit: int = Query(20, ge=1, le=100)):
    client = Consumer({"bootstrap.servers": config.BROKERS, "group.id": "warehouse-dlq-viewer",
                       "enable.auto.commit": False, "enable.auto.offset.store": False})
    records, assignments, heads = [], [], {}
    try:
        for partition in range(config.PARTITIONS):
            low, high = client.get_watermark_offsets(TopicPartition(config.DLQ, partition), timeout=3)
            if high > low:
                assignments.append(TopicPartition(config.DLQ, partition, max(low, high - limit)))
                heads[partition] = high
        client.assign(assignments)
        deadline = time.monotonic() + 4
        while heads and time.monotonic() < deadline:
            msg = client.poll(.2)
            if msg is None or msg.error():
                continue
            records.append({**json.loads(msg.value()), "dlq_partition": msg.partition(), "dlq_offset": msg.offset()})
            if msg.offset() + 1 >= heads.get(msg.partition(), 0):
                heads.pop(msg.partition(), None)
        return sorted(records, key=lambda x: x["failed_at"], reverse=True)[:limit]
    finally:
        client.close()


@app.get("/diagnostics/lag", tags=["Diagnostics"])
def consumer_lag():
    with monitor_lock:
        return lag(monitor)


@app.get("/diagnostics/consistency", tags=["Diagnostics"])
def consistency(level: Literal["ONE", "QUORUM", "ALL"] = "QUORUM"):
    store.health(getattr(ConsistencyLevel, level))
    return {"consistency": level, "result": "read succeeded", "replication_factor": 3}


@app.get("/schemas", tags=["Diagnostics"])
def schemas():
    result = []
    for version in (1, 2):
        response = codec.client.get(f"/subjects/{config.SUBJECT}/versions/{version}")
        response.raise_for_status()
        result.append(response.json())
    return {"subject": config.SUBJECT, "compatibility": "BACKWARD", "versions": result}


@app.post("/demo/consumer/{action}", tags=["Diagnostics"])
def control(action: Literal["pause", "resume"]):
    response = httpx.post(f"http://consumer:8000/control/{action}", timeout=5)
    response.raise_for_status()
    return response.json()


@app.post("/demo/burst", status_code=202, tags=["Diagnostics"])
def burst(count: int = Query(20, ge=1, le=200), warehouse_id: str = "WH-LAG"):
    ids = []
    for _ in range(count):
        event = Event(warehouse_id=warehouse_id, event_type="PRODUCT_RECEIVED",
                      product_id="SKU-LAG", zone_id="ZONE-A", quantity=1)
        ids.append(send_event(event)["event_id"])
    return {"count": count, "warehouse_id": warehouse_id, "event_ids": ids}
