"""
ClickHouse + Kafka POC - Test Producer

Sends JSON messages to the 'events' Kafka topic, then queries
ClickHouse to verify they were consumed via the Kafka engine +
Materialized View pipeline.

Run after: ./start.sh && ./setup.sh
Usage:  source .venv/bin/activate
        python test_producer.py
"""

import json
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer
from clickhouse_driver import Client


KAFKA_BOOTSTRAP = "localhost:9092"
KAFKA_TOPIC = "events"

CLICKHOUSE_HOST = "localhost"
CLICKHOUSE_PORT = 9001

NUM_MESSAGES = 20
PRODUCE_INTERVAL_SEC = 0.2


def make_event(seq: int) -> dict:
    """Build a single event record matching the ClickHouse schema."""
    names = ["alpha", "beta", "gamma", "delta", "epsilon"]
    return {
        "id": seq,
        "name": random.choice(names),
        "value": round(random.uniform(0.0, 100.0), 4),
        "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
    }


def produce_messages():
    print(f"[Producer] Connecting to Kafka at {KAFKA_BOOTSTRAP} ...")
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
        retries=3,
        request_timeout_ms=10_000,
    )

    print(f"[Producer] Sending {NUM_MESSAGES} messages to topic '{KAFKA_TOPIC}' ...")
    for i in range(1, NUM_MESSAGES + 1):
        event = make_event(i)
        future = producer.send(KAFKA_TOPIC, value=event)
        record_metadata = future.get(timeout=10)
        print(
            f"  Sent id={event['id']:>3}  name={event['name']:<8}  "
            f"value={event['value']:>8.4f}  "
            f"offset={record_metadata.offset}"
        )
        time.sleep(PRODUCE_INTERVAL_SEC)

    producer.flush()
    producer.close()
    print(f"[Producer] Done. All {NUM_MESSAGES} messages sent.\n")


def query_clickhouse(wait_seconds: int = 10):
    """
    Poll ClickHouse until rows appear (the Kafka engine + MV pipeline
    has a short lag of ~1–3s by default).
    """
    print(f"[ClickHouse] Waiting {wait_seconds}s for consumption pipeline...")
    time.sleep(wait_seconds)

    print(f"[ClickHouse] Connecting to {CLICKHOUSE_HOST}:{CLICKHOUSE_PORT} ...")
    client = Client(host=CLICKHOUSE_HOST, port=CLICKHOUSE_PORT)

    # Retry loop: MV can take a few extra seconds on first activation
    max_attempts = 5
    for attempt in range(1, max_attempts + 1):
        rows = client.execute("SELECT count() FROM default.events")
        count = rows[0][0]
        print(f"  Attempt {attempt}/{max_attempts}: row count = {count}")
        if count >= NUM_MESSAGES:
            break
        if attempt < max_attempts:
            print("  Waiting 3s more...")
            time.sleep(3)

    # Show latest 5 rows ordered by timestamp desc
    print("\n[ClickHouse] Latest 5 rows in default.events:")
    print(f"  {'id':>6}  {'name':<10}  {'value':>10}  {'timestamp'}")
    print("  " + "-" * 55)
    rows = client.execute(
        "SELECT id, name, value, timestamp "
        "FROM default.events "
        "ORDER BY timestamp DESC "
        "LIMIT 5"
    )
    for row in rows:
        print(f"  {row[0]:>6}  {row[1]:<10}  {row[2]:>10.4f}  {row[3]}")

    print("\n[ClickHouse] Full row count:", client.execute("SELECT count() FROM default.events")[0][0])
    client.disconnect()


if __name__ == "__main__":
    import sys
    loop_mode = "--loop" in sys.argv

    if loop_mode:
        print("🔄 Continuous mode: Sending messages every 1 minute (Ctrl+C to stop)\n")
        attempt = 0
        try:
            while True:
                attempt += 1
                print(f"\n{'='*60}")
                print(f"Batch #{attempt} - {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
                print('='*60)
                produce_messages()
                print(f"Waiting 60 seconds before next batch...")
                time.sleep(60)
        except KeyboardInterrupt:
            print("\n\n✓ Stopped by user")
    else:
        produce_messages()
        query_clickhouse(wait_seconds=8)
