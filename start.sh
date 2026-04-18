#!/bin/bash
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

echo "==> Starting containers..."
docker compose -f "$PROJECT_DIR/docker-compose.yml" up -d

echo "==> Waiting for Zookeeper (port 2181)..."
attempts=0
until nc -z -w2 localhost 2181 2>/dev/null; do
  attempts=$((attempts + 1))
  if [ $attempts -ge 30 ]; then
    echo "ERROR: Zookeeper did not become reachable after 60s"
    exit 1
  fi
  echo "  ... waiting ($attempts/30)"
  sleep 2
done
echo "  Zookeeper is up."

echo "==> Waiting for Kafka (port 9092)..."
attempts=0
until nc -z -w2 localhost 9092 2>/dev/null; do
  attempts=$((attempts + 1))
  if [ $attempts -ge 40 ]; then
    echo "ERROR: Kafka did not become reachable after 80s"
    exit 1
  fi
  echo "  ... waiting ($attempts/40)"
  sleep 2
done
echo "  Port open. Waiting 5s for broker election..."
sleep 5

echo "==> Waiting for ClickHouse HTTP (port 8123)..."
attempts=0
until curl -sf http://localhost:8123/ping > /dev/null 2>&1; do
  attempts=$((attempts + 1))
  if [ $attempts -ge 30 ]; then
    echo "ERROR: ClickHouse did not become reachable after 60s"
    exit 1
  fi
  echo "  ... waiting ($attempts/30)"
  sleep 2
done
echo "  ClickHouse is up."

echo ""
echo "All services healthy. Run ./setup.sh to create topics and tables."
