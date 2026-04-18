#!/bin/bash
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

echo "=========================================="
echo "ClickHouse + Kafka POC - Full Setup & Run"
echo "=========================================="
echo ""

# Step 1: Start containers
echo "Step 1: Starting Docker containers..."
echo "=========================================="
"$PROJECT_DIR/start.sh"
echo ""

# Step 2: Setup Kafka & ClickHouse
echo "Step 2: Setting up Kafka topic & ClickHouse tables..."
echo "=========================================="
"$PROJECT_DIR/setup.sh"
echo ""

# Step 3: Install Python dependencies
echo "Step 3: Installing Python dependencies..."
echo "=========================================="
if [ -d "$PROJECT_DIR/.venv" ]; then
  source "$PROJECT_DIR/.venv/bin/activate"
else
  echo "ERROR: Virtual environment not found at $PROJECT_DIR/.venv"
  echo "Please create one with: python3 -m venv .venv"
  exit 1
fi

pip install -q -r "$PROJECT_DIR/requirements.txt"
echo "  Dependencies installed."
echo ""

# Step 4: Run the test producer
echo "Step 4: Running test producer..."
echo "=========================================="
python "$PROJECT_DIR/test_producer.py"
echo ""

echo ""
echo "=========================================="
echo "✓ All done!"
echo "=========================================="
echo ""
echo "📊 Access ClickHouse:"
echo "  🌐 Web UI:    http://localhost:8123/play"
echo "  💻 CLI:       docker compose exec clickhouse clickhouse-client"
echo "  🔗 REST API:  http://localhost:8123/?query=SELECT%20*%20FROM%20default.events"
echo ""
echo "📈 View data:"
echo "  curl \"http://localhost:8123/?query=SELECT%20count()%20FROM%20default.events\""
echo ""
echo "🔄 Run continuous producer (every 1 min):"
echo "  python test_producer.py --loop"
echo ""
echo "🧹 Cleanup when done:"
echo "  docker compose down -v"
echo "=========================================="
