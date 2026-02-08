# Architecture: Hudi Flink Streaming Write Pipeline

## Pipeline Overview

```
                          Flink Streaming Write Pipeline
 ┌──────────────────────────────────────────────────────────────────────┐
 │                                                                      │
 │  ┌──────────┐    ┌───────────┐    ┌──────────────┐    ┌──────────┐  │
 │  │  Source   │───>│ Bootstrap │───>│   Bucket     │───>│  Stream  │  │
 │  │ (Kafka/  │    │  (load    │    │  Assignment  │    │  Write   │  │
 │  │  DataGen)│    │  index)   │    │  (route to   │    │ (buffer  │  │
 │  └──────────┘    └───────────┘    │  file groups)│    │  & flush)│  │
 │                                   └──────────────┘    └─────┬────┘  │
 │                                                             │       │
 │                        ┌────────────────────────────────────┘       │
 │                        │                                            │
 │                        v                                            │
 │              ┌─────────────────┐     ┌────────────┐                │
 │              │   Coordinator   │────>│  Hudi      │                │
 │              │  (commit on     │     │  Timeline   │                │
 │              │   checkpoint)   │     │  (.hoodie/) │                │
 │              └────────┬────────┘     └────────────┘                │
 │                       │                                             │
 │              ┌────────┴────────────────────┐                       │
 │              │            │                │                       │
 │              v            v                v                       │
 │         ┌─────────┐ ┌──────────┐  ┌──────────────┐               │
 │         │Compaction│ │Clustering│  │  Hive Sync   │               │
 │         │(MOR only)│ │(optional)│  │  (optional)  │               │
 │         └─────────┘ └──────────┘  └──────────────┘               │
 │                                                                      │
 └──────────────────────────────────────────────────────────────────────┘
```

## Data Flow Through the Pipeline

### 1. Source Ingestion
Records enter the pipeline from Kafka, DataGen, or another Flink source.

### 2. Bootstrap (Upsert Mode Only)
Loads existing record-key-to-file-group mappings from prior commits.
This enables the pipeline to route updates to the correct file groups.

### 3. Bucket Assignment
```
                    FLINK_STATE Index          BUCKET Index
                    ─────────────────          ────────────
Input Records ──>  keyBy(recordKey)           partitionCustom()
                        │                          │
                        v                          v
                   BucketAssignFunction     BucketIndexPartitioner
                        │                    hash(key) % bucketNum
                        v                          │
                   keyBy(fileId)                   v
                        │              BucketStreamWriteOperator
                        v
                   StreamWriteFunction
```

### 4. Record Buffering (StreamWriteFunction)
```
Incoming Records
      │
      v
┌─────────────────────────────┐
│  In-Memory Buffer           │
│  Map<bucketId, records>     │
│                             │
│  Flush triggers:            │
│  1. Batch full (5000 recs)  │
│  2. Memory full (128 MB)    │
│  3. Checkpoint barrier      │
└──────────┬──────────────────┘
           │
           v
┌─────────────────────────────┐
│  Pre-Combine (optional)     │
│  Deduplicate by recordKey   │
│  Keep record with highest   │
│  precombine field value     │
└──────────┬──────────────────┘
           │
           v
┌─────────────────────────────┐
│  Write Client               │
│  insert() / upsert()        │
│  Returns List<WriteStatus>  │
└──────────┬──────────────────┘
           │
           v
    WriteMetadataEvent
    (sent to coordinator)
```

### 5. Commit Coordination (StreamWriteOperatorCoordinator)
```
Checkpoint Start
      │
      v
Start new REQUESTED instant
      │
      v
Transition to INFLIGHT
      │
      v
Write tasks process records
      │
      v
Checkpoint Complete
      │
      v
Collect WriteMetadataEvents from ALL tasks
      │
      v
┌─────────────────────┐
│  All tasks reported? │
│  Yes ──> Commit      │
│  No  ──> Wait/Retry  │
└─────────────────────┘
      │
      v
Schedule compaction/clustering (if enabled)
```

## Table Types

### Copy-on-Write (COW)
- Rewrites the entire Parquet file on every update
- Read performance: fast (no merge required)
- Write performance: slower (full file rewrite)
- Best for: read-heavy workloads, smaller updates

### Merge-on-Read (MOR)
- Writes updates to delta log files (Avro)
- Reads merge base file + log files at query time
- Write performance: faster (append-only logs)
- Read performance: slightly slower (merge overhead)
- Compaction merges logs into base files periodically
- Best for: write-heavy workloads, real-time ingestion

## Index Types

| Index | State | Routing | Best For |
|-------|-------|---------|----------|
| FLINK_STATE | Flink state backend | keyBy(recordKey) | General purpose, moderate scale |
| BUCKET | None (stateless) | hash(key) % N | High throughput, fixed partitioning |
| RECORD_INDEX | Hudi metadata table | Metadata lookup | Global dedup across partitions |
