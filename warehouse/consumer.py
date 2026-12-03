from contextlib import asynccontextmanager
import logging
import threading
import time

from cassandra import DriverException
from confluent_kafka import Consumer, KafkaException, TopicPartition
from fastapi import FastAPI, Response
from fastapi.responses import JSONResponse
from prometheus_client import Counter, Gauge, Histogram, generate_latest, CONTENT_TYPE_LATEST

from warehouse import config
from warehouse.avro import AvroCodec
from warehouse.db import connect_with_retry
from warehouse.domain import canonical, DomainError, EVENT_TYPES
from warehouse.engine import Processor
from warehouse.kafka import producer, publish, observer, lag

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("warehouse.consumer")
processed = Counter("events_processed_total", "Successfully applied events", ["event_type"])
outcomes = Counter("event_outcomes_total", "Completed records by outcome", ["status"])
duration = Histogram("event_processing_duration_seconds", "Per-record processing duration",
                     buckets=(.005, .01, .025, .05, .1, .25, .5, 1, 2, 5, 10))
write_errors = Counter("cassandra_write_errors_total", "Failed Cassandra write attempts")
lag_gauge = Gauge("consumer_lag", "HEAD minus committed offset", ["partition"])
for event_type in EVENT_TYPES:
    processed.labels(event_type)
pause_requested = threading.Event()
stopping = threading.Event()
store = None
running = False
observation_lock = threading.Lock()
observation = None


def new_consumer():
    client = Consumer({"bootstrap.servers": config.BROKERS, "group.id": config.GROUP,
                       "enable.auto.commit": False, "enable.auto.offset.store": False,
                       "auto.offset.reset": "earliest", "allow.auto.create.topics": False,
                       "max.poll.interval.ms": 600000, "session.timeout.ms": 10000})
    client.subscribe([config.TOPIC])
    return client


def commit_or_rejoin(client, message):
    try:
        client.commit(message=message, asynchronous=False)
        return client, True
    except KafkaException:
        # Membership may expire during a long DB outage. Rejoin from committed
        # offsets; persisted plans and event IDs make an uncertain commit safe.
        log.exception("Commit not confirmed; reconnecting without advancing offsets")
        client.close()
        return new_consumer(), False


def consume():
    global running
    client = new_consumer()
    codec = AvroCodec()
    dlq_producer = producer()

    def send_dlq(value):
        publish(dlq_producer, config.DLQ, value["record_id"], canonical(value).encode())

    processor = Processor(store, send_dlq)
    running = True
    msg = None
    paused_assignment = None
    try:
        while not stopping.is_set():
            if pause_requested.is_set() and msg is None:
                assigned = client.assignment()
                if assigned:
                    client.pause(assigned)
                    paused_assignment = assigned
                msg = client.poll(.2)
                continue
            if paused_assignment:
                client.resume(client.assignment())
                paused_assignment = None
            if msg is None:
                msg = client.poll(.5)
            if msg is None:
                continue
            if msg.error():
                log.error("Kafka error: %s", msg.error())
                msg = None
                continue
            started = time.monotonic()
            try:
                decode_error, event = None, None
                try:
                    event = codec.decode(msg.value())
                except DomainError as exc:
                    decode_error = exc
                timestamp_ms = msg.timestamp()[1]
                meta = {"topic": msg.topic(), "partition": msg.partition(), "offset": msg.offset(),
                        "timestamp_ms": timestamp_ms if timestamp_ms >= 0 else int(time.time() * 1000),
                        "key": msg.key().decode(errors="replace") if msg.key() else None}
                status, event_type = processor.process(event, meta, msg.value(), decode_error)
                # Synchronous commit of this record only, never the fetched position.
                client, committed = commit_or_rejoin(client, msg)
                if not committed:
                    msg = None
                    paused_assignment = None
                    stopping.wait(2)
                    continue
                if status == "APPLIED":
                    processed.labels(event_type).inc()
                outcomes.labels(status).inc()
                duration.observe(time.monotonic() - started)
                log.info("event_id=%s event_type=%s partition=%s offset=%s status=%s",
                         (event or {}).get("event_id"), event_type, msg.partition(), msg.offset(), status)
                msg = None
            except DriverException:
                log.exception("Cassandra unavailable; record retained, offset NOT committed")
                stopping.wait(2)
            except Exception:
                log.exception("Transient processing error; offset NOT committed")
                stopping.wait(2)
    finally:
        running = False
        client.close()


@asynccontextmanager
async def lifespan(app):
    global store, observation
    store = connect_with_retry()
    store.on_write_error = write_errors.inc
    observation = observer()
    stopping.clear()
    worker = threading.Thread(target=consume, daemon=True)
    worker.start()
    yield
    stopping.set()
    worker.join(timeout=20)
    observation.close()
    store.close()


app = FastAPI(title="Warehouse Consumer", lifespan=lifespan)


@app.get("/health")
def health():
    try:
        if not running:
            raise RuntimeError("Consumer loop is not running")
        store.health()
        with observation_lock:
            observation.get_watermark_offsets(TopicPartition(config.TOPIC, 0),
                                              timeout=2, cached=False)
        return {"status": "ok", "paused": pause_requested.is_set()}
    except Exception as exc:
        return JSONResponse(status_code=503, content={"status": "unavailable", "detail": str(exc)})


@app.get("/metrics")
def metrics():
    try:
        with observation_lock:
            for item in lag(observation):
                lag_gauge.labels(str(item["partition"])).set(item["lag"])
    except KafkaException:
        pass
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/control/pause", tags=["Local demo"])
def pause():
    pause_requested.set()
    return {"paused": True, "note": "An in-flight event may finish before the pause"}


@app.post("/control/resume", tags=["Local demo"])
def resume():
    pause_requested.clear()
    return {"paused": False}
