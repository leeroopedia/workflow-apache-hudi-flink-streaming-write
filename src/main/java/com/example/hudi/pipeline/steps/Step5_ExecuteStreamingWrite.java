package com.example.hudi.pipeline.steps;

import com.example.hudi.config.PipelineConfig;
import com.example.hudi.schema.HudiTableSchema;

import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Step 5: Execute the streaming write pipeline.
 *
 * <p>This step creates the data source and submits the INSERT INTO statement
 * that triggers the Hudi streaming write pipeline. Internally, Hudi's
 * {@code Pipelines.hoodieStreamWrite()} constructs the following operator chain:
 *
 * <h2>Non-Bucket Index Pipeline</h2>
 * <pre>
 * DataStream&lt;RowData&gt; source
 *     |
 *     v
 * [Bootstrap] -- Loads existing index from prior commits
 *     |          (maps recordKey -> fileId for upserts)
 *     v
 * keyBy(recordKey) -> BucketAssignFunction [bucket_assigner]
 *     |                 Parallelism: BUCKET_ASSIGN_TASKS
 *     |                 Assigns each record to a file group
 *     v
 * keyBy(fileId) -> StreamWriteFunction [stream_write]
 *     |              Parallelism: WRITE_TASKS
 *     |              Buffers records in memory by {partition}_{fileId}
 *     |              Flushes on: batch full, memory full, or checkpoint
 *     |              Sends WriteMetadataEvent to coordinator
 *     v
 * StreamWriteOperatorCoordinator
 *     |  Manages the instant lifecycle:
 *     |  1. Start REQUESTED instant
 *     |  2. Transition to INFLIGHT
 *     |  3. Collect WriteMetadataEvent from all tasks
 *     |  4. On checkpoint complete: commit instant
 *     |  5. Schedule compaction/clustering if needed
 *     v
 * [Optional: Compaction] -- For MOR tables
 * [Optional: Clustering] -- For data layout optimization
 * [Optional: Clean]      -- Remove old file versions
 * </pre>
 *
 * <h2>Bucket Index Pipeline</h2>
 * <pre>
 * DataStream&lt;RowData&gt; source
 *     |
 *     v
 * partitionCustom(BucketIndexPartitioner) -- hash(recordKey) % bucketNum
 *     |
 *     v
 * BucketStreamWriteOperator
 *     |  Combines assignment and write in a single operator
 *     |  No two-stage shuffle needed
 *     v
 * StreamWriteOperatorCoordinator (same as above)
 * </pre>
 *
 * <h2>Record Buffering (StreamWriteFunction)</h2>
 * <p>The write function buffers records in memory, organized by bucket
 * ({partition}_{fileId}). Flushing occurs when:
 * <ul>
 *   <li>A bucket exceeds {@code WRITE_BATCH_SIZE} records</li>
 *   <li>Total buffer exceeds {@code WRITE_TASK_MAX_SIZE} bytes</li>
 *   <li>A Flink checkpoint is triggered (flush all remaining)</li>
 * </ul>
 *
 * <p>On flush, the function:
 * <ol>
 *   <li>Optionally deduplicates records if pre-combine is enabled</li>
 *   <li>Calls the write client (insert/upsert/delete/overwrite)</li>
 *   <li>Collects {@code WriteStatus} results</li>
 *   <li>Sends a {@code WriteMetadataEvent} to the coordinator</li>
 * </ol>
 *
 * <h2>Source Reference</h2>
 * <p>Based on:
 * <ul>
 *   <li>{@code Pipelines.java:L345-419} - pipeline wiring</li>
 *   <li>{@code StreamWriteFunction.java:L112-521} - record buffering and flushing</li>
 *   <li>{@code StreamWriteOperatorCoordinator.java:L114-755} - commit coordination</li>
 * </ul>
 */
public class Step5_ExecuteStreamingWrite {

    private static final Logger LOG = LoggerFactory.getLogger(Step5_ExecuteStreamingWrite.class);

    /**
     * Create the source table and submit the streaming write job.
     *
     * @param tableEnv Flink table environment
     * @param config pipeline configuration
     */
    public static void execute(StreamTableEnvironment tableEnv, PipelineConfig config) {
        // Create the data source table
        String sourceTable = createSourceTable(tableEnv, config);

        // Create the INSERT INTO statement
        HudiTableSchema schema = new HudiTableSchema(config);
        String insertDml = schema.toInsertDML(sourceTable);

        LOG.info("Submitting streaming write job...");
        LOG.info("DML: {}", insertDml);

        // Execute the INSERT - this triggers the full Hudi pipeline:
        // Source -> [Bootstrap] -> BucketAssign -> StreamWrite -> [Compaction] -> [Clean]
        tableEnv.executeSql(insertDml);

        LOG.info("Streaming write pipeline submitted successfully");
        LOG.info("  Source: {} ({})", sourceTable, config.getSourceType());
        LOG.info("  Sink:   {} ({})", config.getTableName(), config.getTableType());
        LOG.info("  Commit frequency: every {}ms (checkpoint interval)",
                config.getCheckpointIntervalMs());
    }

    /**
     * Create the source table based on configuration.
     * Supports Kafka and DataGen sources.
     */
    private static String createSourceTable(StreamTableEnvironment tableEnv, PipelineConfig config) {
        String sourceType = config.getSourceType().toLowerCase();

        switch (sourceType) {
            case "kafka":
                return createKafkaSource(tableEnv, config);
            case "datagen":
            default:
                return createDataGenSource(tableEnv, config);
        }
    }

    /**
     * Create a DataGen source for testing/demo purposes.
     * Generates random records matching the Hudi table schema.
     */
    private static String createDataGenSource(StreamTableEnvironment tableEnv, PipelineConfig config) {
        String sourceName = "datagen_source";

        String ddl = "CREATE TABLE " + sourceName + " (\n"
                + "    uuid      STRING,\n"
                + "    name      STRING,\n"
                + "    age       INT,\n"
                + "    ts        BIGINT,\n"
                + "    partition STRING\n"
                + ") WITH (\n"
                + "    'connector'                    = 'datagen',\n"
                + "    'rows-per-second'              = '" + config.getDatagenRowsPerSecond() + "',\n"
                + "    'fields.uuid.kind'             = 'random',\n"
                + "    'fields.uuid.length'           = '10',\n"
                + "    'fields.name.kind'             = 'random',\n"
                + "    'fields.name.length'           = '8',\n"
                + "    'fields.age.kind'              = 'random',\n"
                + "    'fields.age.min'               = '18',\n"
                + "    'fields.age.max'               = '80',\n"
                + "    'fields.ts.kind'               = 'sequence',\n"
                + "    'fields.ts.start'              = '1',\n"
                + "    'fields.ts.end'                = '999999999',\n"
                + "    'fields.partition.kind'         = 'random',\n"
                + "    'fields.partition.length'       = '3'\n"
                + ")";

        LOG.info("Creating DataGen source: {} rows/sec", config.getDatagenRowsPerSecond());
        tableEnv.executeSql(ddl);
        return sourceName;
    }

    /**
     * Create a Kafka source for production streaming ingestion.
     * Reads JSON-encoded records from a Kafka topic.
     */
    private static String createKafkaSource(StreamTableEnvironment tableEnv, PipelineConfig config) {
        String sourceName = "kafka_source";

        String ddl = "CREATE TABLE " + sourceName + " (\n"
                + "    uuid      STRING,\n"
                + "    name      STRING,\n"
                + "    age       INT,\n"
                + "    ts        BIGINT,\n"
                + "    partition STRING\n"
                + ") WITH (\n"
                + "    'connector'                    = 'kafka',\n"
                + "    'topic'                        = '" + config.getKafkaTopic() + "',\n"
                + "    'properties.bootstrap.servers'  = '" + config.getKafkaBootstrapServers() + "',\n"
                + "    'properties.group.id'           = '" + config.getTableName() + "-writer',\n"
                + "    'scan.startup.mode'             = 'earliest-offset',\n"
                + "    'format'                        = 'json',\n"
                + "    'json.fail-on-missing-field'    = 'false',\n"
                + "    'json.ignore-parse-errors'      = 'true'\n"
                + ")";

        LOG.info("Creating Kafka source: topic={}, servers={}",
                config.getKafkaTopic(), config.getKafkaBootstrapServers());
        tableEnv.executeSql(ddl);
        return sourceName;
    }
}
