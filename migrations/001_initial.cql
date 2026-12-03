CREATE TABLE IF NOT EXISTS processing_state (
    warehouse_id text PRIMARY KEY, partition_id int, revision bigint,
    state text, pending_token text, pending text
);
CREATE TABLE IF NOT EXISTS inventory_by_product_zone (
    warehouse_id text, product_id text, zone_id text,
    available_quantity int, reserved_quantity int, version bigint,
    PRIMARY KEY ((warehouse_id, product_id), zone_id)
);
CREATE TABLE IF NOT EXISTS inventory_by_product (
    warehouse_id text, product_id text, total_available int, total_reserved int,
    version bigint, PRIMARY KEY ((warehouse_id, product_id))
);
CREATE TABLE IF NOT EXISTS inventory_by_zone (
    warehouse_id text, zone_id text, product_id text,
    available_quantity int, reserved_quantity int, version bigint,
    PRIMARY KEY ((warehouse_id, zone_id), product_id)
);
CREATE TABLE IF NOT EXISTS orders_by_id (
    warehouse_id text, order_id text, status text, items_json text, holds_json text,
    version bigint, PRIMARY KEY ((warehouse_id, order_id))
);
CREATE TABLE IF NOT EXISTS processed_events (
    warehouse_id text, event_id text, payload_hash text, status text,
    reason text, event_type text, schema_version int, partition_id int, kafka_offset bigint,
    PRIMARY KEY ((warehouse_id, event_id))
);
CREATE TABLE IF NOT EXISTS event_history (
    warehouse_id text, event_day date, partition_id int, kafka_offset bigint,
    event_id text, event_type text, status text, original_json text, reason text,
    PRIMARY KEY ((warehouse_id, event_day), partition_id, kafka_offset)
) WITH CLUSTERING ORDER BY (partition_id ASC, kafka_offset DESC);
