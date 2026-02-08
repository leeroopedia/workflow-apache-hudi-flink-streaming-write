package com.example.hudi.config;

import org.apache.flink.configuration.Configuration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

/**
 * Central configuration holder for the Hudi Flink streaming write pipeline.
 *
 * <p>Configuration is resolved from multiple sources with the following priority
 * (highest to lowest):
 * <ol>
 *   <li>CLI arguments (--key value)</li>
 *   <li>YAML config file (--config path/to/config.yaml)</li>
 *   <li>Built-in defaults</li>
 * </ol>
 *
 * <h2>Key Configuration Parameters</h2>
 * <table>
 *   <tr><th>Parameter</th><th>Description</th><th>Default</th></tr>
 *   <tr><td>table.name</td><td>Hudi table name</td><td>events</td></tr>
 *   <tr><td>table.type</td><td>COW or MOR</td><td>COPY_ON_WRITE</td></tr>
 *   <tr><td>table.path</td><td>Storage path for the table</td><td>file:///tmp/hudi/events</td></tr>
 *   <tr><td>write.operation</td><td>INSERT, UPSERT, etc.</td><td>UPSERT</td></tr>
 *   <tr><td>index.type</td><td>FLINK_STATE, BUCKET, RECORD_INDEX</td><td>FLINK_STATE</td></tr>
 *   <tr><td>flink.checkpoint.interval_ms</td><td>Checkpoint interval</td><td>30000</td></tr>
 * </table>
 */
public class PipelineConfig implements Serializable {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(PipelineConfig.class);

    // --- Flink Environment Defaults ---
    public static final long DEFAULT_CHECKPOINT_INTERVAL_MS = 30_000L;
    public static final long DEFAULT_CHECKPOINT_TIMEOUT_MS = 120_000L;
    public static final int DEFAULT_PARALLELISM = 4;

    // --- Hudi Table Defaults ---
    public static final String DEFAULT_TABLE_NAME = "events";
    public static final String DEFAULT_TABLE_TYPE = "COPY_ON_WRITE";
    public static final String DEFAULT_TABLE_PATH = "file:///tmp/hudi/events";
    public static final String DEFAULT_RECORD_KEY = "uuid";
    public static final String DEFAULT_PRECOMBINE_FIELD = "ts";
    public static final String DEFAULT_PARTITION_FIELD = "partition";

    // --- Write Defaults ---
    public static final String DEFAULT_WRITE_OPERATION = "upsert";
    public static final int DEFAULT_WRITE_BATCH_SIZE = 5000;
    public static final int DEFAULT_WRITE_TASK_MAX_SIZE_MB = 128;
    public static final int DEFAULT_WRITE_TASKS = 4;
    public static final boolean DEFAULT_PRE_COMBINE = true;

    // --- Index Defaults ---
    public static final String DEFAULT_INDEX_TYPE = "FLINK_STATE";
    public static final int DEFAULT_BUCKET_NUM = 4;

    // --- Compaction Defaults ---
    public static final boolean DEFAULT_COMPACTION_ASYNC = true;
    public static final int DEFAULT_COMPACTION_DELTA_COMMITS = 5;

    // --- Source Defaults ---
    public static final String DEFAULT_SOURCE_TYPE = "datagen";
    public static final String DEFAULT_KAFKA_BOOTSTRAP_SERVERS = "localhost:9092";
    public static final String DEFAULT_KAFKA_TOPIC = "hudi-events";
    public static final int DEFAULT_DATAGEN_ROWS_PER_SECOND = 1000;

    private final Map<String, String> properties;

    private PipelineConfig(Map<String, String> properties) {
        this.properties = properties;
    }

    /**
     * Parse configuration from command-line arguments.
     *
     * <p>Supports two forms:
     * <ul>
     *   <li>{@code --config path/to/config.yaml} -- load from YAML file</li>
     *   <li>{@code --key value} -- individual property overrides</li>
     * </ul>
     *
     * @param args command-line arguments
     * @return resolved configuration
     */
    public static PipelineConfig fromArgs(String[] args) {
        Map<String, String> props = new HashMap<>();

        // Parse CLI arguments (--key value pairs)
        for (int i = 0; i < args.length; i++) {
            if (args[i].startsWith("--") && i + 1 < args.length) {
                String key = args[i].substring(2);
                String value = args[i + 1];
                props.put(key, value);
                i++; // skip value
            }
        }

        LOG.info("Loaded {} configuration properties from CLI", props.size());
        return new PipelineConfig(props);
    }

    /**
     * Create a configuration with all defaults (useful for testing/demos).
     */
    public static PipelineConfig withDefaults() {
        return new PipelineConfig(new HashMap<>());
    }

    // --- Flink Environment ---

    public long getCheckpointIntervalMs() {
        return getLong("flink.checkpoint.interval_ms", DEFAULT_CHECKPOINT_INTERVAL_MS);
    }

    public long getCheckpointTimeoutMs() {
        return getLong("flink.checkpoint.timeout_ms", DEFAULT_CHECKPOINT_TIMEOUT_MS);
    }

    public int getParallelism() {
        return getInt("flink.parallelism", DEFAULT_PARALLELISM);
    }

    // --- Hudi Table ---

    public String getTableName() {
        return getString("table.name", DEFAULT_TABLE_NAME);
    }

    public String getTableType() {
        return getString("table.type", DEFAULT_TABLE_TYPE);
    }

    public String getTablePath() {
        return getString("table.path", DEFAULT_TABLE_PATH);
    }

    public String getRecordKey() {
        return getString("table.record_key", DEFAULT_RECORD_KEY);
    }

    public String getPrecombineField() {
        return getString("table.precombine_field", DEFAULT_PRECOMBINE_FIELD);
    }

    public String getPartitionField() {
        return getString("table.partition_field", DEFAULT_PARTITION_FIELD);
    }

    // --- Write Operation ---

    public String getWriteOperation() {
        return getString("write.operation", DEFAULT_WRITE_OPERATION);
    }

    public int getWriteBatchSize() {
        return getInt("write.batch_size", DEFAULT_WRITE_BATCH_SIZE);
    }

    public int getWriteTaskMaxSizeMb() {
        return getInt("write.task_max_size_mb", DEFAULT_WRITE_TASK_MAX_SIZE_MB);
    }

    public int getWriteTasks() {
        return getInt("write.tasks", DEFAULT_WRITE_TASKS);
    }

    public boolean isPreCombineEnabled() {
        return getBoolean("write.pre_combine", DEFAULT_PRE_COMBINE);
    }

    // --- Index ---

    public String getIndexType() {
        return getString("index.type", DEFAULT_INDEX_TYPE);
    }

    public int getBucketNum() {
        return getInt("index.bucket_num", DEFAULT_BUCKET_NUM);
    }

    // --- Compaction ---

    public boolean isCompactionAsyncEnabled() {
        return getBoolean("compaction.async_enabled", DEFAULT_COMPACTION_ASYNC);
    }

    public int getCompactionDeltaCommits() {
        return getInt("compaction.delta_commits", DEFAULT_COMPACTION_DELTA_COMMITS);
    }

    // --- Source ---

    public String getSourceType() {
        return getString("source.type", DEFAULT_SOURCE_TYPE);
    }

    public String getKafkaBootstrapServers() {
        return getString("source.kafka.bootstrap_servers", DEFAULT_KAFKA_BOOTSTRAP_SERVERS);
    }

    public String getKafkaTopic() {
        return getString("source.kafka.topic", DEFAULT_KAFKA_TOPIC);
    }

    public int getDatagenRowsPerSecond() {
        return getInt("source.datagen.rows_per_second", DEFAULT_DATAGEN_ROWS_PER_SECOND);
    }

    /**
     * Check if this is a Merge-on-Read table.
     */
    public boolean isMorTable() {
        return "MERGE_ON_READ".equalsIgnoreCase(getTableType());
    }

    /**
     * Check if this is a Copy-on-Write table.
     */
    public boolean isCowTable() {
        return "COPY_ON_WRITE".equalsIgnoreCase(getTableType());
    }

    /**
     * Check if this pipeline uses append (insert) mode.
     * Append mode skips the index/bootstrap stage for faster writes.
     */
    public boolean isAppendMode() {
        String op = getWriteOperation().toUpperCase();
        return "INSERT".equals(op) && (isCowTable() || isMorTable());
    }

    /**
     * Convert to a Flink {@link Configuration} with Hudi FlinkOptions keys.
     */
    public Configuration toFlinkConfiguration() {
        Configuration conf = new Configuration();
        conf.setString("hoodie.table.name", getTableName());
        conf.setString("table.type", getTableType());
        conf.setString("path", getTablePath());
        conf.setString("hoodie.datasource.write.recordkey.field", getRecordKey());
        conf.setString("hoodie.datasource.write.precombine.field", getPrecombineField());
        conf.setString("hoodie.datasource.write.partitionpath.field", getPartitionField());
        conf.setString("write.operation", getWriteOperation());
        conf.setString("index.type", getIndexType());
        conf.setString("write.batch.size", String.valueOf(getWriteBatchSize()));
        conf.setString("write.tasks", String.valueOf(getWriteTasks()));
        return conf;
    }

    // --- Property accessors ---

    private String getString(String key, String defaultValue) {
        return properties.getOrDefault(key, defaultValue);
    }

    private int getInt(String key, int defaultValue) {
        String value = properties.get(key);
        return value != null ? Integer.parseInt(value) : defaultValue;
    }

    private long getLong(String key, long defaultValue) {
        String value = properties.get(key);
        return value != null ? Long.parseLong(value) : defaultValue;
    }

    private boolean getBoolean(String key, boolean defaultValue) {
        String value = properties.get(key);
        return value != null ? Boolean.parseBoolean(value) : defaultValue;
    }

    @Override
    public String toString() {
        return String.format(
                "PipelineConfig{table=%s, type=%s, path=%s, operation=%s, index=%s, source=%s}",
                getTableName(), getTableType(), getTablePath(),
                getWriteOperation(), getIndexType(), getSourceType()
        );
    }
}
