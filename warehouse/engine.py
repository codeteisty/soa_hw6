import base64
from datetime import datetime, timezone
import hashlib
import json

from warehouse import config
from warehouse.domain import DomainError, canonical, fingerprint, transition, validate_id


class Processor:
    def __init__(self, store, send_dlq):
        self.store = store
        self.send_dlq = send_dlq

    def process(self, event, meta, raw, decode_error=None):
        event = event or {}
        try:
            warehouse = validate_id(event.get("warehouse_id"), "warehouse_id")
            if meta.get("key") != warehouse:
                raise DomainError("Kafka key must equal warehouse_id", "INVALID_KEY")
        except DomainError:
            warehouse = f"__invalid_partition_{meta['partition']}"
        token = f"{meta['topic']}:{meta['partition']}:{meta['offset']}"
        while True:
            checkpoint = self.store.checkpoint(warehouse, meta["partition"])
            if checkpoint["partition_id"] != meta["partition"]:
                # Never mix incomparable offsets from different partitions in one warehouse.
                raise RuntimeError("Warehouse partition changed; keep topic partition count and key stable")
            if checkpoint.get("pending_token"):
                self.complete(warehouse, checkpoint["pending_token"], json.loads(checkpoint["pending"]))
                continue
            if checkpoint["revision"] >= meta["offset"]:
                return "REPLAY", event.get("event_type", "UNKNOWN")
            plan = self.plan(event, meta, raw, warehouse, json.loads(checkpoint["state"]), decode_error)
            if self.store.claim(warehouse, checkpoint["revision"], token, plan):
                self.complete(warehouse, token, plan)
                return plan["status"], plan["event_type"]

    def complete(self, warehouse, token, plan):
        # A retry reuses this saved absolute write-set and the same Cassandra timestamp.
        if plan["dlq"] is not None:
            self.send_dlq(plan["dlq"])
        self.store.apply_batch(plan)
        self.store.finish(warehouse, token, plan)

    def plan(self, event, meta, raw, warehouse, current, decode_error):
        original = {key: value for key, value in event.items() if not key.startswith("_")}
        event_id = str(event.get("event_id") or f"record:{meta['partition']}:{meta['offset']}")
        payload_hash = fingerprint(event) if event else hashlib.sha256(raw or b"").hexdigest()
        previous = self.store.processed(warehouse, event_id)
        kind = event.get("event_type", "UNKNOWN")
        result = "APPLIED"
        reason = ""
        error_code = None
        products, orders = set(), set()
        next_state = current
        mark = previous is None
        try:
            if decode_error:
                raise decode_error
            if meta.get("key") != warehouse:
                raise DomainError("Kafka key must equal warehouse_id", "INVALID_KEY")
            if previous:
                if previous["payload_hash"] != payload_hash:
                    raise DomainError("event_id reused with a different payload", "EVENT_ID_CONFLICT")
                result = "DUPLICATE"
            else:
                next_state, result, products, orders = transition(current, event)
                if len(canonical(next_state).encode()) > config.MAX_STATE_BYTES:
                    raise DomainError("Warehouse snapshot exceeds 1 MB demo limit", "WAREHOUSE_TOO_LARGE")
        except DomainError as exc:
            next_state, products, orders = current, set(), set()
            result, reason, error_code = "DLQ", str(exc), exc.code
        failed_at = datetime.fromtimestamp(meta["timestamp_ms"] / 1000, timezone.utc).isoformat()
        dlq = None
        if result == "DLQ":
            dlq = {"original_event": original, "original_bytes_base64": base64.b64encode(raw or b"").decode(),
                   "error_reason": reason, "error_code": error_code,
                   "failed_at": datetime.now(timezone.utc).isoformat(),
                   "kafka_metadata": meta, "record_id": f"{meta['topic']}:{meta['partition']}:{meta['offset']}"}
        return {"warehouse": warehouse, "offset": meta["offset"], "partition": meta["partition"],
                "state": next_state, "products": sorted(products), "orders": sorted(orders),
                "event_id": event_id, "event_type": kind, "status": result, "reason": reason,
                "hash": payload_hash, "mark_processed": mark, "original": original,
                "schema_version": event.get("_schema_version", 0), "day": failed_at[:10], "dlq": dlq}
