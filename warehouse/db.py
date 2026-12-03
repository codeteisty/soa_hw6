import json
import time

from cassandra import ConsistencyLevel, DriverException
from cassandra.cluster import Cluster, EXEC_PROFILE_DEFAULT, ExecutionProfile
from cassandra.policies import DCAwareRoundRobinPolicy, TokenAwarePolicy, FallthroughRetryPolicy
from cassandra.query import BatchStatement, BatchType, dict_factory, SimpleStatement

from warehouse import config
from warehouse.domain import canonical, empty_state


class Store:
    def __init__(self, keyspace=True):
        profile = ExecutionProfile(
            load_balancing_policy=TokenAwarePolicy(DCAwareRoundRobinPolicy(local_dc="dc1")),
            consistency_level=ConsistencyLevel.QUORUM,
            serial_consistency_level=ConsistencyLevel.LOCAL_SERIAL,
            retry_policy=FallthroughRetryPolicy(), request_timeout=5,
            row_factory=dict_factory,
        )
        self.cluster = Cluster(config.CONTACT_POINTS, execution_profiles={EXEC_PROFILE_DEFAULT: profile})
        try:
            self.session = self.cluster.connect(config.KEYSPACE if keyspace else None)
        except Exception:
            self.cluster.shutdown()
            raise
        self.prepared = {}
        self.on_write_error = lambda: None

    def close(self):
        self.cluster.shutdown()

    def execute(self, query, values=(), consistency=None):
        try:
            if query not in self.prepared:
                self.prepared[query] = self.session.prepare(query)
            statement = self.prepared[query].bind(values)
            if consistency is not None:
                statement.consistency_level = consistency
            return self.session.execute(statement)
        except DriverException:
            if not query.lstrip().upper().startswith("SELECT"):
                self.on_write_error()
            raise

    def health(self, consistency=ConsistencyLevel.QUORUM):
        return self.execute("SELECT value FROM health_probe WHERE id=?", ("ready",), consistency).one()

    def checkpoint(self, warehouse, partition):
        self.execute(
            "INSERT INTO processing_state (warehouse_id,partition_id,revision,state) VALUES (?,?,?,?) IF NOT EXISTS",
            (warehouse, partition, -1, canonical(empty_state())),
        )
        return self.execute("SELECT * FROM processing_state WHERE warehouse_id=?", (warehouse,)).one()

    def state(self, warehouse):
        record = self.execute("SELECT * FROM processing_state WHERE warehouse_id=?", (warehouse,)).one()
        return json.loads(record["state"]) if record else empty_state()

    def claim(self, warehouse, revision, token, plan):
        return self.execute(
            "UPDATE processing_state SET pending_token=?,pending=? WHERE warehouse_id=? "
            "IF revision=? AND pending_token=null", (token, canonical(plan), warehouse, revision),
        ).one()["[applied]"]

    def finish(self, warehouse, token, plan):
        return self.execute(
            "UPDATE processing_state SET state=?,revision=?,pending_token=null,pending=null "
            "WHERE warehouse_id=? IF pending_token=?",
            (canonical(plan["state"]), plan["offset"], warehouse, token),
        ).one()["[applied]"]

    def processed(self, warehouse, event_id):
        return self.execute("SELECT * FROM processed_events WHERE warehouse_id=? AND event_id=?",
                            (warehouse, event_id)).one()

    def apply_batch(self, plan):
        batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=ConsistencyLevel.QUORUM)
        ts = config.WRITE_TIMESTAMP_BASE + plan["offset"]

        def insert(table, record):
            cols = list(record)
            query = f"INSERT INTO {table} ({','.join(cols)}) VALUES ({','.join('?' for _ in cols)}) USING TIMESTAMP ?"
            if query not in self.prepared:
                self.prepared[query] = self.session.prepare(query)
            batch.add(self.prepared[query], [record[c] for c in cols] + [ts])

        warehouse = plan["warehouse"]
        version = plan["offset"]
        for product in plan["products"]:
            rows = [r for r in plan["state"]["inventory"].values() if r["product_id"] == product]
            for row in rows:
                entry = {"warehouse_id": warehouse, "product_id": product, "zone_id": row["zone_id"],
                         "available_quantity": row["available"], "reserved_quantity": row["reserved"],
                         "version": version, "supplier_id": row.get("supplier_id")}
                insert("inventory_by_product_zone", entry)
                insert("inventory_by_zone", entry)
            insert("inventory_by_product", {
                "warehouse_id": warehouse, "product_id": product, "version": version,
                "total_available": sum(r["available"] for r in rows),
                "total_reserved": sum(r["reserved"] for r in rows),
            })
        for order_id in plan["orders"]:
            order = plan["state"]["orders"][order_id]
            insert("orders_by_id", {"warehouse_id": warehouse, "order_id": order_id,
                   "status": order["status"], "items_json": canonical(order["items"]),
                   "holds_json": canonical(order["holds"]), "version": version})
        if plan["mark_processed"]:
            insert("processed_events", {
                "warehouse_id": warehouse, "event_id": plan["event_id"], "payload_hash": plan["hash"],
                "status": plan["status"], "reason": plan["reason"], "event_type": plan["event_type"],
                "schema_version": plan["schema_version"], "partition_id": plan["partition"],
                "kafka_offset": plan["offset"],
            })
        insert("event_history", {
            "warehouse_id": warehouse, "event_day": plan["day"], "partition_id": plan["partition"],
            "kafka_offset": plan["offset"], "event_id": plan["event_id"], "event_type": plan["event_type"],
            "status": plan["status"], "original_json": canonical(plan["original"]), "reason": plan["reason"],
        })
        try:
            self.session.execute(batch)
        except DriverException:
            self.on_write_error()
            raise


def connect_with_retry(keyspace=True, attempts=90):
    for attempt in range(attempts):
        try:
            return Store(keyspace)
        except Exception:
            if attempt == attempts - 1:
                raise
            time.sleep(2)


def simple(query, consistency=ConsistencyLevel.QUORUM):
    return SimpleStatement(query, consistency_level=consistency)
