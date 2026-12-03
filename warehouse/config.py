import os

BROKERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
TOPIC = "warehouse-events"
DLQ = "warehouse-events-dlq"
GROUP = "warehouse-state-consumer"
PARTITIONS = 3
REGISTRY = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
SUBJECT = TOPIC + "-value"
CONTACT_POINTS = os.getenv("CASSANDRA_CONTACT_POINTS", "cassandra-1,cassandra-2,cassandra-3").split(",")
KEYSPACE = "warehouse"
DEFAULT_ZONES = {"ZONE-A": 10000, "ZONE-B": 10000, "ZONE-C": 10000}
MAX_STATE_BYTES = 1_000_000
# Same warehouse always has the same Kafka partition. Retry keeps exactly the same timestamp.
WRITE_TIMESTAMP_BASE = 1_700_000_000_000_000
