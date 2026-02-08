# Apache Hudi Flink Streaming Write

> Ingest streaming data into Apache Hudi lakehouse tables using Apache Flink, with support for upserts, exactly-once semantics, and automatic table optimization.

## Overview

### What is this?

This project demonstrates how to build a streaming data ingestion pipeline that writes continuously arriving data (from Kafka or other sources) into Apache Hudi tables on a data lake. Hudi provides record-level insert, update, and delete capabilities on top of data lake storage (HDFS, S3, GCS), and Flink provides the streaming execution engine with checkpoint-based exactly-once guarantees.

### Why use this?

Without Hudi, data lakes are append-only: you can add new files, but you can't efficiently update or delete individual records. This is a problem for CDC (change data capture), late-arriving data, and GDPR compliance. Hudi solves this by adding a transaction layer and indexing on top of Parquet/Avro files. The Flink integration makes it possible to do this continuously, with sub-minute commit latency and exactly-once delivery semantics tied to Flink's checkpoint mechanism.

### When to use this?

Use this pipeline when you have a continuous stream of data that needs to be ingested into a Hudi table with:

- **Upsert support** - incoming records may update existing rows
- **Exactly-once semantics** - no duplicate or lost records
- **Sub-minute commit latency** - data available for queries within seconds
- **Automatic compaction** - MOR tables optimized in the background

**Example use cases:**
- Real-time CDC ingestion from databases into a data lakehouse
- Streaming event data from Kafka into queryable Hudi tables
- IoT sensor data ingestion with late-arriving update support
- Continuous ETL with deduplication and record-level updates

---

## Quick Start

### Prerequisites

- **Java 11+**
- **Apache Flink 1.18+** (with `FLINK_HOME` set)
- **Apache Maven 3.8+** (for building)
- **Apache Hudi 1.0.0** (bundled via Maven dependency)

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-apache-hudi-flink-streaming-write.git
cd workflow-apache-hudi-flink-streaming-write
mvn clean package -DskipTests
```

### Basic Usage

**Option A: Flink SQL (simplest)**

Start the Flink SQL CLI and paste the demo SQL:

```bash
$FLINK_HOME/bin/sql-client.sh

-- Inside sql-client, paste from:
-- scripts/flink-sql-demo.sql
```

**Option B: DataGen demo (no Kafka needed)**

```bash
./scripts/run-datagen-demo.sh
```

**Option C: Kafka pipeline**

```bash
./scripts/run-kafka-pipeline.sh \
    --source.kafka.bootstrap_servers localhost:9092 \
    --source.kafka.topic my-events
```

After a few checkpoints (~30 seconds), verify data:

```bash
ls /tmp/hudi/demo_events/.hoodie/*.commit
```

---

## Project Structure

```
workflow-apache-hudi-flink-streaming-write/
├── README.md                                   # This file
├── pom.xml                                     # Maven build (Flink + Hudi deps)
├── config/
│   └── default-pipeline.yaml                   # All tunable parameters
├── scripts/
│   ├── run-datagen-demo.sh                     # Demo with synthetic data
│   ├── run-kafka-pipeline.sh                   # Production Kafka pipeline
│   └── flink-sql-demo.sql                      # Pure Flink SQL walkthrough
├── src/main/java/com/example/hudi/
│   ├── HudiFlinkStreamingWriteJob.java         # Main entry point
│   ├── config/
│   │   └── PipelineConfig.java                 # Configuration parsing
│   ├── schema/
│   │   └── HudiTableSchema.java                # DDL generation and schema mgmt
│   └── pipeline/
│       ├── StreamingWritePipeline.java          # 6-step pipeline orchestrator
│       └── steps/
│           ├── Step1_ConfigureFlinkEnvironment.java
│           ├── Step2_DefineHudiTableSchema.java
│           ├── Step3_ConfigureWriteOperation.java
│           ├── Step4_ConfigureBucketAssignment.java
│           ├── Step5_ExecuteStreamingWrite.java
│           └── Step6_VerifyWriteResults.java
├── docs/
│   └── architecture.md                         # Pipeline architecture diagrams
└── .gitignore
```

**Why this structure?** The code is organized to mirror the 6-step workflow of the Hudi Flink streaming write pipeline. Each step is a separate class that documents the corresponding Hudi internals (which APIs are called, what configuration is used, and how data flows). This makes it easy to understand the pipeline by reading the steps in order, while also serving as a runnable reference implementation.

---

## Configuration

All pipeline parameters are configurable via `config/default-pipeline.yaml` or CLI arguments. CLI arguments override YAML values.

### Key Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `table.name` | Hudi table name | `events` |
| `table.type` | `COPY_ON_WRITE` or `MERGE_ON_READ` | `COPY_ON_WRITE` |
| `table.path` | Storage path (file://, hdfs://, s3://) | `file:///tmp/hudi/events` |
| `table.record_key` | Field that uniquely identifies each record | `uuid` |
| `table.precombine_field` | Field used for deduplication (highest wins) | `ts` |
| `table.partition_field` | Field used for physical data partitioning | `partition` |
| `write.operation` | `INSERT`, `UPSERT`, `BULK_INSERT`, `DELETE` | `upsert` |
| `write.batch_size` | Records per bucket before flush | `5000` |
| `write.tasks` | Write operator parallelism | `4` |
| `index.type` | `FLINK_STATE`, `BUCKET`, `RECORD_INDEX` | `FLINK_STATE` |
| `index.bucket_num` | Buckets per partition (for BUCKET index) | `4` |
| `flink.checkpoint.interval_ms` | Checkpoint interval (= commit frequency) | `30000` |
| `flink.parallelism` | Default job parallelism | `4` |
| `source.type` | `kafka` or `datagen` | `datagen` |
| `compaction.async_enabled` | Enable async compaction (MOR only) | `true` |
| `compaction.delta_commits` | Commits between compactions | `5` |

### Example: MOR Table with Bucket Index

```bash
./scripts/run-datagen-demo.sh \
    --table.type MERGE_ON_READ \
    --index.type BUCKET \
    --index.bucket_num 8 \
    --compaction.async_enabled true \
    --compaction.delta_commits 3
```

---

## Detailed Usage

### Step-by-Step Guide

The pipeline executes 6 steps, each corresponding to a key phase of the Hudi Flink write path:

#### Step 1: Configure Flink Environment

Sets up the Flink `StreamExecutionEnvironment` with checkpointing. Hudi uses Flink checkpoints to trigger commits: each completed checkpoint = one Hudi commit on the timeline. The checkpoint interval directly controls commit frequency.

**Key insight:** `maxConcurrentCheckpoints` must be 1 because the `StreamWriteOperatorCoordinator` manages one instant at a time.

#### Step 2: Define Hudi Table Schema

Creates the Hudi table via Flink SQL DDL. Under the hood, `HoodieTableFactory.createDynamicTableSink()` validates the schema, infers the Avro schema from the Flink RowType, and selects the appropriate key generator.

**Key insight:** The PRIMARY KEY in DDL maps to the Hudi record key. The PARTITIONED BY clause maps to the partition path.

#### Step 3: Configure Write Operation

Selects the write strategy (INSERT/UPSERT/BULK_INSERT/DELETE) and infers task parallelism. `OptionsResolver.isAppendMode()` determines whether to use the simpler append pipeline or the full upsert pipeline with bootstrap and bucket assignment.

#### Step 4: Configure Bucket Assignment

Routes incoming records to file groups. The `BucketAssigner` handles small file packing (routing inserts to undersized file groups) and new file creation. The pipeline uses a two-stage shuffle: first by record key (for assignment), then by file ID (for writing).

#### Step 5: Execute Streaming Write

The `StreamWriteFunction` buffers records in memory organized by `{partition}_{fileId}`. On checkpoint, all buffers are flushed and `WriteMetadataEvent` is sent to the coordinator. The `StreamWriteOperatorCoordinator` collects events from all tasks and commits the instant atomically.

#### Step 6: Verify Write Results

Check the `.hoodie` timeline directory for completed commits, query the table via Flink SQL, and monitor Flink metrics for throughput.

### COW vs MOR Decision Guide

| Factor | Copy-on-Write | Merge-on-Read |
|--------|---------------|---------------|
| Write latency | Higher (full file rewrite) | Lower (append to log) |
| Read latency | Lower (no merge needed) | Higher (merge base + logs) |
| Storage efficiency | Higher (no log overhead) | Lower (base + log files) |
| Compaction needed | No | Yes (merges logs into base) |
| Best for | Read-heavy, batch analytics | Write-heavy, real-time ingestion |

### Index Type Decision Guide

| Factor | FLINK_STATE | BUCKET | RECORD_INDEX |
|--------|-------------|--------|--------------|
| State overhead | Flink state backend | None | Hudi metadata table |
| Scalability | Limited by state size | Excellent | Excellent |
| Flexibility | Dynamic routing | Fixed bucket count | Global dedup |
| Best for | General purpose | High throughput | Cross-partition dedup |

---

## Development

### Building

```bash
mvn clean package -DskipTests
```

### Running Locally

```bash
# Start a local Flink cluster
$FLINK_HOME/bin/start-cluster.sh

# Submit the job
./scripts/run-datagen-demo.sh

# Monitor at http://localhost:8081

# Stop the cluster
$FLINK_HOME/bin/stop-cluster.sh
```

---

## References

- [Apache Hudi Documentation](https://hudi.apache.org/docs/overview)
- [Hudi Flink Quick Start Guide](https://hudi.apache.org/docs/flink-quick-start-guide)
- [Hudi Write Operations](https://hudi.apache.org/docs/write_operations)
- [Apache Hudi Source Repository](https://github.com/apache/hudi)
- [Apache Flink Documentation](https://flink.apache.org/docs/stable/)

### Key Source Files (Apache Hudi)

| Component | Source File |
|-----------|------------|
| Entry point | `HoodieFlinkStreamer.java` |
| Table factory | `HoodieTableFactory.java` |
| Pipeline wiring | `Pipelines.java` |
| Write function | `StreamWriteFunction.java` |
| Coordinator | `StreamWriteOperatorCoordinator.java` |
| Bucket assignment | `BucketAssigner.java`, `BucketAssignFunction.java` |
| Options resolver | `OptionsResolver.java` |
| Options inference | `OptionsInference.java` |

---

## License

This project is provided as an educational reference implementation. Apache Hudi and Apache Flink are licensed under the [Apache License 2.0](https://www.apache.org/licenses/LICENSE-2.0).
