import json
from pathlib import Path
import time

from cassandra import InvalidRequest
from confluent_kafka.admin import AdminClient, NewTopic

from warehouse import config
from warehouse.avro import AvroCodec
from warehouse.db import connect_with_retry, simple


def main():
    store = connect_with_retry(keyspace=False)
    store.session.execute(simple(
        "CREATE KEYSPACE IF NOT EXISTS warehouse WITH replication = "
        "{'class':'NetworkTopologyStrategy','dc1':3} AND durable_writes=true"
    ))
    store.session.set_keyspace(config.KEYSPACE)
    store.session.execute(simple("CREATE TABLE IF NOT EXISTS schema_migrations (version text PRIMARY KEY)"))
    for path in sorted(Path("migrations").glob("*.cql")):
        if store.execute("SELECT version FROM schema_migrations WHERE version=?", (path.name,)).one():
            continue
        for statement in path.read_text().split(";"):
            if statement.strip():
                try:
                    store.session.execute(simple(statement))
                except InvalidRequest as exc:
                    if not (statement.strip().startswith("ALTER TABLE") and "already exist" in str(exc)):
                        raise
        store.execute("INSERT INTO schema_migrations (version) VALUES (?)", (path.name,))
        print("Applied", path.name, flush=True)
    store.session.execute(simple("CREATE TABLE IF NOT EXISTS health_probe (id text PRIMARY KEY, value text)"))
    store.execute("INSERT INTO health_probe (id,value) VALUES (?,?)", ("ready", "ok"))
    store.close()
    admin = AdminClient({"bootstrap.servers": config.BROKERS})
    known = admin.list_topics(timeout=10).topics
    topics = [NewTopic(name, num_partitions=config.PARTITIONS, replication_factor=1)
              for name in (config.TOPIC, config.DLQ) if name not in known]
    if topics:
        for result in admin.create_topics(topics).values():
            result.result(20)
    for attempt in range(60):
        try:
            codec = AvroCodec()
            codec.register()
            print(json.dumps({"schemas": codec.ids, "compatibility": "BACKWARD"}), flush=True)
            return
        except Exception:
            if attempt == 59:
                raise
            time.sleep(2)


if __name__ == "__main__":
    main()
