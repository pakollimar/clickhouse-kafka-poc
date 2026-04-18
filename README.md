# ClickHouse + Kafka POC

A proof-of-concept demonstrating ClickHouse's native Kafka integration. ClickHouse subscribes directly to a Kafka topic and stores messages in a MergeTree table via a Materialized View.

## Architecture

```
Kafka Topic "events"
        ↓
ClickHouse Kafka Engine Table
        ↓
Materialized View (auto-pipes data)
        ↓
MergeTree Storage Table (persistent data)
```

## Prerequisites

- Docker & Docker Compose
- Python 3.8+
- ~2GB free disk space (for Docker images)

## Quick Start

### 1. Clone and Setup

```bash
git clone <repo-url>
cd PythonProject
python3 -m venv .venv
source .venv/bin/activate
```

### 2. Run Everything

```bash
./run.sh
```

This will:
- Start Zookeeper, Kafka, and ClickHouse
- Create Kafka topic `events`
- Create ClickHouse tables (storage + Kafka engine + MV)
- Send 20 test messages
- Verify data in ClickHouse

## Manual Workflow

If you prefer to run steps separately:

```bash
# Step 1: Start containers (takes ~2 min on first run)
./start.sh

# Step 2: Create Kafka topic & ClickHouse tables
./setup.sh

# Step 3: Install Python dependencies
pip install -r requirements.txt

# Step 4: Run test producer
python test_producer.py
```

## Access ClickHouse

### Web UI
```
http://localhost:8123/play
```
(No password required)

### Command Line
```bash
docker compose exec clickhouse clickhouse-client
```

### REST API / curl
```bash
# View row count
curl "http://localhost:8123/?query=SELECT%20count()%20FROM%20default.events"

# View all data (formatted)
curl "http://localhost:8123/?query=SELECT%20*%20FROM%20default.events&format=PrettyCompactMonoBlock"
```

## Continuous Producer (Stream Data)

Send messages every 1 minute:

```bash
python test_producer.py --loop
```

Press `Ctrl+C` to stop.

## View Data

### Latest messages
```bash
docker compose exec clickhouse clickhouse-client --query "SELECT * FROM default.events ORDER BY timestamp DESC LIMIT 10"
```

### Statistics
```bash
docker compose exec clickhouse clickhouse-client --query "SELECT name, COUNT(*) as cnt, AVG(value) as avg_val FROM default.events GROUP BY name"
```

### Row count
```bash
docker compose exec clickhouse clickhouse-client --query "SELECT count() FROM default.events"
```

## Cleanup

Stop and remove all containers and volumes:

```bash
docker compose down -v
```

## Project Files

| File | Purpose |
|------|---------|
| `docker-compose.yml` | Services config (Zookeeper, Kafka, ClickHouse) |
| `start.sh` | Start containers with health checks |
| `setup.sh` | Create Kafka topic & ClickHouse tables |
| `run.sh` | One-command setup + run everything |
| `test_producer.py` | Kafka producer + ClickHouse verifier |
| `requirements.txt` | Python dependencies |
| `clickhouse-users.xml` | ClickHouse network config |

## Troubleshooting

### Container won't start
```bash
docker compose logs <service-name>  # Check logs
docker compose down -v              # Clean and retry
./run.sh                             # Start again
```

### Kafka not receiving messages
- Verify Kafka is healthy: `docker compose ps`
- Check producer logs: `python test_producer.py`

### ClickHouse queries timeout
- Wait a bit longer for MV to process messages
- Check ClickHouse is running: `docker compose exec clickhouse clickhouse-client --query "SELECT 1"`

## Notes

- **Kafka broker address**: Internal Docker uses `kafka:29092`, host uses `localhost:9092`
- **ClickHouse native port**: `9001` (mapped from internal `9000`)
- **HTTP API**: `8123`
- **Data format**: JSON (JSONEachRow)
- **Storage engine**: MergeTree (always query `events` table, not `events_kafka`)

## How It Works Internally

### Architecture Flow

```
Kafka Topic "events"
        ↓
events_kafka (Kafka Engine - reads messages)
        ↓
events_mv (Materialized View - transforms & inserts)
        ↓
events (MergeTree - permanent storage ✅ query this!)
```

### 1. Kafka Engine Table (`events_kafka`)

```sql
CREATE TABLE IF NOT EXISTS default.events_kafka (
  id        UInt64,
  name      String,
  value     Float64
)
ENGINE = Kafka()
SETTINGS
  kafka_broker_list     = 'kafka:29092',         -- Kafka address (internal Docker network)
  kafka_topic_list      = 'events',              -- Topic to subscribe to
  kafka_group_name      = 'clickhouse_consumer', -- Consumer group name
  kafka_format          = 'JSONEachRow',         -- Message format (JSON)
  kafka_num_consumers   = 1,                     -- Number of consumers
  kafka_skip_broken_messages = 0;                -- Fail on bad messages (strict mode)
```

**What it does:** Acts as a cursor/reader that subscribes to the Kafka topic. When ClickHouse starts, it automatically connects to Kafka and begins polling for messages. This is NOT a storage table—messages are ephemeral here.

### 2. Materialized View (`events_mv`)

```sql
CREATE MATERIALIZED VIEW IF NOT EXISTS default.events_mv
TO default.events
AS SELECT id, name, value, now() as timestamp
   FROM default.events_kafka;
```

**What it does:** Continuously watches the `events_kafka` table. Every time a new message arrives in Kafka, the MV automatically:
- Reads it from `events_kafka`
- Transforms it (adds current timestamp)
- Inserts it into the `events` table

This is the "glue" that connects the ephemeral Kafka cursor to permanent storage.

### 3. Storage Table (`events`)

```sql
CREATE TABLE IF NOT EXISTS default.events (
  id        UInt64,
  name      String,
  value     Float64,
  timestamp DateTime
)
ENGINE = MergeTree()
ORDER BY (timestamp, id);
```

**What it does:** A MergeTree table that stores all consumed messages permanently. This is where you query data from. It's optimized for analytical queries and maintains data durability.

### Key Technical Details

| Component | Purpose | Storage | Query It? |
|-----------|---------|---------|-----------|
| `events_kafka` | Kafka reader/cursor | No (ephemeral) | ❌ No |
| `events_mv` | Auto-pipe data | No (view only) | ❌ No |
| `events` | Persistent data | Yes (MergeTree) | ✅ Yes |

### Network Addresses

- **Internal Docker Network** (`kafka:29092`): Used by ClickHouse running inside Docker
  - ClickHouse → Kafka communication happens here
  - `docker-compose.yml` ensures both containers are on same network

- **Host Network** (`localhost:9092`): Used by test producer on your machine
  - Python script → Kafka communication happens here
  - Dual-listener Kafka config exposes both addresses

### Message Flow Example

1. **Producer sends:** `{"id": 1, "name": "alpha", "value": 45.23}`
2. **Kafka receives:** Message stored in topic `events`, offset 0
3. **ClickHouse polls:** Every 500ms (configurable), checks for new messages
4. **Kafka Engine reads:** Parses JSON, validates schema
5. **Materialized View triggers:** Automatically executes INSERT
6. **Storage table gets:** Row inserted into `events` table
7. **Query retrieves:** `SELECT * FROM default.events` returns the data

## What You'll Learn

- ✅ ClickHouse Kafka engine setup and polling mechanism
- ✅ Materialized Views for real-time data pipelines
- ✅ Docker Compose multi-service orchestration
- ✅ Kafka producer in Python with reliability guarantees
- ✅ ClickHouse data querying and MergeTree storage
- ✅ Network configuration for Docker containers