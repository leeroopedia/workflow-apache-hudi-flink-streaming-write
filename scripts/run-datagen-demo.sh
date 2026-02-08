#!/usr/bin/env bash
# ==============================================================================
# Run the Hudi Flink Streaming Write demo with DataGen source.
#
# This script submits a Flink job that generates random records and writes them
# into a Hudi table on local storage. No Kafka or external dependencies required.
#
# Usage:
#   ./scripts/run-datagen-demo.sh                           # COW table (default)
#   ./scripts/run-datagen-demo.sh --table.type MERGE_ON_READ  # MOR table
#   ./scripts/run-datagen-demo.sh --write.operation INSERT     # Append mode
#
# Prerequisites:
#   - Apache Flink 1.18+ installed and FLINK_HOME set
#   - Project built: mvn clean package -DskipTests
# ==============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
JAR_FILE="$PROJECT_DIR/target/hudi-flink-streaming-write-1.0.0.jar"

# Check prerequisites
if [ -z "${FLINK_HOME:-}" ]; then
    echo "ERROR: FLINK_HOME is not set."
    echo "Please set FLINK_HOME to your Flink installation directory."
    echo "Example: export FLINK_HOME=/opt/flink-1.18.1"
    exit 1
fi

if [ ! -f "$JAR_FILE" ]; then
    echo "JAR not found: $JAR_FILE"
    echo "Building project..."
    cd "$PROJECT_DIR" && mvn clean package -DskipTests
fi

echo "=== Apache Hudi Flink Streaming Write Demo ==="
echo "JAR:    $JAR_FILE"
echo "Config: DataGen source -> Hudi table"
echo ""

# Default arguments (can be overridden via CLI)
DEFAULT_ARGS=(
    --source.type datagen
    --source.datagen.rows_per_second 100
    --table.path "file:///tmp/hudi/demo_events"
    --table.name "demo_events"
    --flink.checkpoint.interval_ms 15000
    --flink.parallelism 2
    --write.tasks 2
)

echo "Submitting Flink job..."
"$FLINK_HOME/bin/flink" run \
    -c com.example.hudi.HudiFlinkStreamingWriteJob \
    "$JAR_FILE" \
    "${DEFAULT_ARGS[@]}" \
    "$@"
