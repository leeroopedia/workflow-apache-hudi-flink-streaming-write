-- ==============================================================================
-- Flink SQL Demo: Hudi Streaming Write
-- ==============================================================================
-- This SQL script demonstrates Hudi streaming writes using pure Flink SQL.
-- Execute these statements in the Flink SQL CLI (sql-client.sh).
--
-- Usage:
--   $FLINK_HOME/bin/sql-client.sh
--   Then paste each section below.
-- ==============================================================================

-- ============================================================
-- Section 1: Environment Configuration
-- ============================================================
-- Set checkpointing (triggers Hudi commits)
SET 'execution.checkpointing.interval' = '15s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'execution.checkpointing.max-concurrent-checkpoints' = '1';

-- Set parallelism
SET 'parallelism.default' = '2';

-- ============================================================
-- Section 2: Create a DataGen Source (for demo)
-- ============================================================
CREATE TABLE datagen_source (
    uuid      STRING,
    name      STRING,
    age       INT,
    ts        BIGINT,
    partition STRING
) WITH (
    'connector'                   = 'datagen',
    'rows-per-second'             = '100',
    'fields.uuid.kind'            = 'random',
    'fields.uuid.length'          = '10',
    'fields.name.kind'            = 'random',
    'fields.name.length'          = '8',
    'fields.age.kind'             = 'random',
    'fields.age.min'              = '18',
    'fields.age.max'              = '80',
    'fields.ts.kind'              = 'sequence',
    'fields.ts.start'             = '1',
    'fields.ts.end'               = '999999999',
    'fields.partition.kind'        = 'random',
    'fields.partition.length'      = '3'
);

-- ============================================================
-- Section 3A: Copy-on-Write (COW) Table
-- ============================================================
-- COW tables rewrite the entire data file on each update.
-- Best for: read-heavy workloads, simpler data management.

CREATE TABLE hudi_cow_table (
    uuid      STRING PRIMARY KEY NOT ENFORCED,
    name      STRING,
    age       INT,
    ts        BIGINT,
    partition STRING
) PARTITIONED BY (partition)
WITH (
    'connector'                                = 'hudi',
    'path'                                     = 'file:///tmp/hudi/flink_cow_demo',
    'table.type'                               = 'COPY_ON_WRITE',
    'hoodie.datasource.write.recordkey.field'  = 'uuid',
    'hoodie.datasource.write.precombine.field' = 'ts',
    'write.tasks'                              = '2',
    'write.operation'                          = 'upsert'
);

-- Start writing to COW table
INSERT INTO hudi_cow_table
SELECT uuid, name, age, ts, partition FROM datagen_source;

-- ============================================================
-- Section 3B: Merge-on-Read (MOR) Table (alternative)
-- ============================================================
-- MOR tables write updates to delta log files, merged on read.
-- Best for: write-heavy workloads, lower write latency.
-- Uncomment to use instead of COW.

-- CREATE TABLE hudi_mor_table (
--     uuid      STRING PRIMARY KEY NOT ENFORCED,
--     name      STRING,
--     age       INT,
--     ts        BIGINT,
--     partition STRING
-- ) PARTITIONED BY (partition)
-- WITH (
--     'connector'                                = 'hudi',
--     'path'                                     = 'file:///tmp/hudi/flink_mor_demo',
--     'table.type'                               = 'MERGE_ON_READ',
--     'hoodie.datasource.write.recordkey.field'  = 'uuid',
--     'hoodie.datasource.write.precombine.field' = 'ts',
--     'write.tasks'                              = '2',
--     'write.operation'                          = 'upsert',
--     'compaction.async.enabled'                 = 'true',
--     'compaction.trigger.strategy'              = 'num_commits',
--     'compaction.delta_commits'                 = '5'
-- );
--
-- INSERT INTO hudi_mor_table
-- SELECT uuid, name, age, ts, partition FROM datagen_source;

-- ============================================================
-- Section 4: Query the Hudi Table
-- ============================================================
-- After a few checkpoints, query the table to see written data:

-- SELECT * FROM hudi_cow_table LIMIT 10;
-- SELECT partition, count(*) as cnt FROM hudi_cow_table GROUP BY partition;

-- ============================================================
-- Section 5: Bucket Index Example (alternative)
-- ============================================================
-- Bucket index provides deterministic record routing without state.
-- Best for: high-throughput workloads where you can fix the bucket count.

-- CREATE TABLE hudi_bucket_table (
--     uuid      STRING PRIMARY KEY NOT ENFORCED,
--     name      STRING,
--     age       INT,
--     ts        BIGINT,
--     partition STRING
-- ) PARTITIONED BY (partition)
-- WITH (
--     'connector'                                = 'hudi',
--     'path'                                     = 'file:///tmp/hudi/flink_bucket_demo',
--     'table.type'                               = 'COPY_ON_WRITE',
--     'hoodie.datasource.write.recordkey.field'  = 'uuid',
--     'hoodie.datasource.write.precombine.field' = 'ts',
--     'write.tasks'                              = '4',
--     'write.operation'                          = 'upsert',
--     'index.type'                               = 'BUCKET',
--     'hoodie.bucket.index.num.buckets'          = '4'
-- );
