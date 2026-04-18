#!/bin/bash
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

echo "==> Creating Kafka topic 'events'..."
docker compose -f "$PROJECT_DIR/docker-compose.yml" exec kafka \
  kafka-topics \
    --create \
    --if-not-exists \
    --bootstrap-server localhost:9092 \
    --topic events \
    --partitions 1 \
    --replication-factor 1

echo "  Topic 'events' ready."

echo "==> Verifying topic..."
docker compose -f "$PROJECT_DIR/docker-compose.yml" exec kafka \
  kafka-topics --describe --bootstrap-server localhost:9092 --topic events

echo ""
echo "==> Creating ClickHouse tables..."

# --- 1. MergeTree storage table (durable store, always query this) ---
docker compose -f "$PROJECT_DIR/docker-compose.yml" exec clickhouse \
  clickhouse-client --query "
    CREATE TABLE IF NOT EXISTS default.events (
      id        UInt64,
      name      String,
      value     Float64,
      timestamp DateTime
    )
    ENGINE = MergeTree()
    ORDER BY (timestamp, id);
  "
echo "  Table 'events' (MergeTree) created."

# --- 2. Kafka engine table (ephemeral cursor, do NOT query directly for reads) ---
docker compose -f "$PROJECT_DIR/docker-compose.yml" exec clickhouse \
  clickhouse-client --query "
    CREATE TABLE IF NOT EXISTS default.events_kafka (
      id        UInt64,
      name      String,
      value     Float64
    )
    ENGINE = Kafka()
    SETTINGS
      kafka_broker_list     = 'kafka:29092',
      kafka_topic_list      = 'events',
      kafka_group_name      = 'clickhouse_consumer',
      kafka_format          = 'JSONEachRow',
      kafka_num_consumers   = 1,
      kafka_skip_broken_messages = 0;
  "
echo "  Table 'events_kafka' (Kafka engine) created."

# --- 3. Materialized View: streams from Kafka table into MergeTree ---
docker compose -f "$PROJECT_DIR/docker-compose.yml" exec clickhouse \
  clickhouse-client --query "
    CREATE MATERIALIZED VIEW IF NOT EXISTS default.events_mv
    TO default.events
    AS SELECT id, name, value, now() as timestamp
       FROM default.events_kafka;
  "
echo "  Materialized View 'events_mv' created."

echo ""
echo "==> Verifying ClickHouse objects..."
docker compose -f "$PROJECT_DIR/docker-compose.yml" exec clickhouse \
  clickhouse-client --query "SHOW TABLES IN default;"

echo ""
echo "Setup complete. Run: source .venv/bin/activate && python test_producer.py"
