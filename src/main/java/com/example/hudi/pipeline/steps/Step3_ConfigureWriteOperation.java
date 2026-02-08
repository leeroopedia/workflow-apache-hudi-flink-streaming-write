package com.example.hudi.pipeline.steps;

import com.example.hudi.config.PipelineConfig;

import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Step 3: Configure the write operation type and infer task parallelism.
 *
 * <p>This step selects the write strategy and configures parallelism for all
 * pipeline operators. It mirrors the logic in {@code OptionsResolver} and
 * {@code OptionsInference} from the Hudi codebase.
 *
 * <h2>Write Operation Types</h2>
 * <table>
 *   <tr><th>Operation</th><th>Use Case</th><th>Index Required</th></tr>
 *   <tr><td>INSERT</td><td>Append-only ingestion</td><td>No</td></tr>
 *   <tr><td>UPSERT</td><td>Insert + update/dedup</td><td>Yes</td></tr>
 *   <tr><td>BULK_INSERT</td><td>Initial data load</td><td>No</td></tr>
 *   <tr><td>DELETE</td><td>Record deletion</td><td>Yes</td></tr>
 * </table>
 *
 * <h2>Pipeline Branch Selection</h2>
 * <p>The {@code OptionsResolver.isAppendMode()} method determines which pipeline
 * branch to use:
 * <ul>
 *   <li><b>Append mode</b>: INSERT on COW (without clustering) or MOR
 *       -> Uses {@code Pipelines.append()} for maximum throughput</li>
 *   <li><b>Upsert mode</b>: UPSERT or INSERT with index
 *       -> Uses {@code Pipelines.hoodieStreamWrite()} with bootstrap and bucket assignment</li>
 * </ul>
 *
 * <h2>Parallelism Inference</h2>
 * <p>The {@code OptionsInference.setupSinkTasks()} method auto-configures parallelism
 * for downstream operators based on environment parallelism:
 * <pre>
 * Environment Parallelism (default)
 *     -> WRITE_TASKS (write operator parallelism)
 *         -> BUCKET_ASSIGN_TASKS (defaults to WRITE_TASKS)
 *         -> COMPACTION_TASKS (defaults to WRITE_TASKS)
 *         -> CLUSTERING_TASKS (defaults to WRITE_TASKS)
 * </pre>
 *
 * <h2>Source Reference</h2>
 * <p>Based on {@code OptionsResolver.java:L83-87} and
 * {@code OptionsInference.java:L62-84} from the Apache Hudi codebase.
 */
public class Step3_ConfigureWriteOperation {

    private static final Logger LOG = LoggerFactory.getLogger(Step3_ConfigureWriteOperation.class);

    /**
     * Configure write operation settings and log the resolved pipeline type.
     *
     * @param tableEnv Flink table environment
     * @param config pipeline configuration
     */
    public static void configure(StreamTableEnvironment tableEnv, PipelineConfig config) {
        String operation = config.getWriteOperation().toUpperCase();
        String tableType = config.getTableType();
        String indexType = config.getIndexType();

        // Determine pipeline branch (mirrors OptionsResolver.isAppendMode)
        boolean appendMode = config.isAppendMode();
        String pipelineType = appendMode ? "APPEND" : "UPSERT";

        LOG.info("Write operation configured:");
        LOG.info("  Operation:     {}", operation);
        LOG.info("  Table type:    {}", tableType);
        LOG.info("  Index type:    {}", indexType);
        LOG.info("  Pipeline mode: {}", pipelineType);
        LOG.info("  Pre-combine:   {}", config.isPreCombineEnabled());

        // Log parallelism settings (mirrors OptionsInference.setupSinkTasks)
        int writeTasks = config.getWriteTasks();
        LOG.info("Task parallelism:");
        LOG.info("  Write tasks:          {}", writeTasks);
        LOG.info("  Bucket assign tasks:  {}", writeTasks);
        LOG.info("  Environment default:  {}", config.getParallelism());

        // Validate configuration
        validateConfig(config);

        // Log compaction settings for MOR tables
        if (config.isMorTable()) {
            LOG.info("MOR table detected - compaction settings:");
            LOG.info("  Async compaction: {}", config.isCompactionAsyncEnabled());
            LOG.info("  Delta commits:    {}", config.getCompactionDeltaCommits());
        }
    }

    /**
     * Validate that the configuration is consistent.
     * Mirrors checks in HoodieTableFactory and OptionsResolver.
     */
    private static void validateConfig(PipelineConfig config) {
        String operation = config.getWriteOperation().toUpperCase();

        // Record key is required for UPSERT and DELETE
        if (("UPSERT".equals(operation) || "DELETE".equals(operation))
                && (config.getRecordKey() == null || config.getRecordKey().isEmpty())) {
            throw new IllegalArgumentException(
                    operation + " requires a record key field. Set 'table.record_key' in configuration.");
        }

        // Bucket index requires bucket_num > 0
        if ("BUCKET".equalsIgnoreCase(config.getIndexType()) && config.getBucketNum() <= 0) {
            throw new IllegalArgumentException(
                    "Bucket index requires index.bucket_num > 0. Current value: " + config.getBucketNum());
        }

        LOG.info("Configuration validation passed");
    }
}
