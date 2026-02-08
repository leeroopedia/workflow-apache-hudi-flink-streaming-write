package com.example.hudi.pipeline.steps;

import com.example.hudi.config.PipelineConfig;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Step 4: Configure bucket assignment and record-to-file-group routing.
 *
 * <p>Bucket assignment determines which file group receives each incoming record.
 * This is the core mechanism that enables Hudi's record-level indexing and
 * efficient upsert operations.
 *
 * <h2>Assignment Strategies</h2>
 *
 * <h3>1. FLINK_STATE Index (Default)</h3>
 * <p>Uses Flink's keyed state to maintain a mapping from record key to file group.
 * The pipeline uses a two-stage shuffle:
 * <pre>
 * Stage 1: keyBy(recordKey) -> BucketAssignFunction
 *     - Assigns each record to a file group (insert or update)
 *     - Manages small file handling (packs into undersized files)
 *     - Creates new file groups when capacity is reached
 *
 * Stage 2: keyBy(fileId) -> StreamWriteFunction
 *     - Ensures all records for one file group go to the same write task
 *     - Prevents write conflicts on the same file
 * </pre>
 *
 * <h3>2. BUCKET Index</h3>
 * <p>Uses deterministic hashing to route records to buckets:
 * <pre>
 * BucketIndexPartitioner: hash(recordKey) % bucketNum -> bucketId
 *     - No state overhead (stateless partitioning)
 *     - Fixed number of buckets per partition
 *     - BucketStreamWriteOperator handles writes per bucket
 * </pre>
 *
 * <h3>3. RECORD_INDEX</h3>
 * <p>Uses Hudi's metadata table for global record-level index:
 * <pre>
 * RecordIndexPartitioner -> MinibatchBucketAssignFunction
 *     - Looks up existing file assignments in the metadata table
 *     - Batches records for efficient index lookups
 *     - Falls back to BucketAssigner for new records
 * </pre>
 *
 * <h2>BucketAssigner Logic</h2>
 * <p>For INSERT records, the {@code BucketAssigner.addInsert()} method follows this priority:
 * <ol>
 *   <li><b>Small files</b>: Pack into existing undersized file groups (compaction candidates)</li>
 *   <li><b>New files from current checkpoint</b>: Reuse recently created file groups if they have capacity</li>
 *   <li><b>Create new file group</b>: Generate a new fileId for this write task</li>
 * </ol>
 *
 * <p>For UPDATE records, {@code BucketAssigner.addUpdate()} simply routes to the
 * file group identified by the index lookup (fileIdHint).
 *
 * <h2>Source Reference</h2>
 * <p>Based on:
 * <ul>
 *   <li>{@code BucketAssigner.java:L52-340} - core assignment logic</li>
 *   <li>{@code BucketAssignFunction.java:L71-241} - Flink operator wrapper</li>
 *   <li>{@code MinibatchBucketAssignFunction.java:L50-176} - batched assignment</li>
 *   <li>{@code RecordIndexPartitioner.java:L39-76} - metadata-based routing</li>
 *   <li>{@code Pipelines.java:L345-419} - pipeline wiring</li>
 * </ul>
 */
public class Step4_ConfigureBucketAssignment {

    private static final Logger LOG = LoggerFactory.getLogger(Step4_ConfigureBucketAssignment.class);

    /**
     * Log the bucket assignment configuration based on the selected index type.
     *
     * @param config pipeline configuration
     */
    public static void configure(PipelineConfig config) {
        String indexType = config.getIndexType().toUpperCase();

        LOG.info("Bucket assignment strategy: {}", indexType);

        switch (indexType) {
            case "FLINK_STATE":
                logFlinkStateIndexConfig(config);
                break;
            case "BUCKET":
                logBucketIndexConfig(config);
                break;
            case "RECORD_INDEX":
                logRecordIndexConfig(config);
                break;
            default:
                LOG.warn("Unknown index type: {}. Falling back to FLINK_STATE behavior.", indexType);
                logFlinkStateIndexConfig(config);
        }
    }

    private static void logFlinkStateIndexConfig(PipelineConfig config) {
        LOG.info("FLINK_STATE index configuration:");
        LOG.info("  Pipeline: keyBy(recordKey) -> BucketAssignFunction -> keyBy(fileId) -> StreamWrite");
        LOG.info("  Bucket assign parallelism: {}", config.getWriteTasks());
        LOG.info("  Small file handling: enabled (packs into undersized file groups)");
        LOG.info("  State backend: managed by Flink checkpoint");
    }

    private static void logBucketIndexConfig(PipelineConfig config) {
        LOG.info("BUCKET index configuration:");
        LOG.info("  Pipeline: BucketIndexPartitioner -> BucketStreamWriteOperator");
        LOG.info("  Buckets per partition: {}", config.getBucketNum());
        LOG.info("  Routing: hash(recordKey) %% {} -> bucketId", config.getBucketNum());
        LOG.info("  State overhead: none (deterministic hashing)");
    }

    private static void logRecordIndexConfig(PipelineConfig config) {
        LOG.info("RECORD_INDEX configuration:");
        LOG.info("  Pipeline: RecordIndexPartitioner -> MinibatchBucketAssignFunction -> StreamWrite");
        LOG.info("  Uses Hudi metadata table for global record-level lookups");
        LOG.info("  Batched lookups for efficient index access");
    }
}
