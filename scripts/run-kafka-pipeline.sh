#!/usr/bin/env bash
# ==============================================================================
# Run the Hudi Flink Streaming Write pipeline with Kafka source.
#
# This script submits a Flink job that consumes JSON records from a Kafka topic
# and writes them into a Hudi table. Suitable for production-like deployments.
#
# Usage:
#   ./scripts/run-kafka-pipeline.sh                                  # Defaults
#   ./scripts/run-kafka-pipeline.sh --source.kafka.topic my-events   # Custom topic
#   ./scripts/run-kafka-pipeline.sh --table.type MERGE_ON_READ       # MOR table
#
# Prerequisites:
#   - Apache Flink 1.18+ installed and FLINK_HOME set
#   - Kafka cluster running with the target topic
#   - Project built: mvn clean package -DskipTests
#
# Kafka Message Format (JSON):
#   {
#       "uuid": "abc123",
#       "name": "Alice",
#       "age": 30,
#       "ts": 1700000000000,
#       "partition": "2024-01"
#   }
# ==============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
JAR_FILE="$PROJECT_DIR/target/hudi-flink-streaming-write-1.0.0.jar"

# Check prerequisites
if [ -z "${FLINK_HOME:-}" ]; then
    echo "ERROR: FLINK_HOME is not set."
    echo "Please set FLINK_HOME to your Flink installation directory."
    exit 1
fi

if [ ! -f "$JAR_FILE" ]; then
    echo "JAR not found: $JAR_FILE"
    echo "Building project..."
    cd "$PROJECT_DIR" && mvn clean package -DskipTests
fi

echo "=== Apache Hudi Flink Streaming Write - Kafka Pipeline ==="
echo "JAR:    $JAR_FILE"
echo ""

# Default arguments (can be overridden via CLI)
DEFAULT_ARGS=(
    --source.type kafka
    --source.kafka.bootstrap_servers "localhost:9092"
    --source.kafka.topic "hudi-events"
    --table.path "file:///tmp/hudi/kafka_events"
    --table.name "kafka_events"
    --table.type "COPY_ON_WRITE"
    --write.operation "upsert"
    --flink.checkpoint.interval_ms 30000
    --flink.parallelism 4
    --write.tasks 4
)

echo "Submitting Flink job..."
"$FLINK_HOME/bin/flink" run \
    -c com.example.hudi.HudiFlinkStreamingWriteJob \
    "$JAR_FILE" \
    "${DEFAULT_ARGS[@]}" \
    "$@"
