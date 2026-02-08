package com.example.hudi;

import com.example.hudi.config.PipelineConfig;
import com.example.hudi.pipeline.StreamingWritePipeline;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Main entry point for the Apache Hudi Flink Streaming Write job.
 *
 * <p>This job demonstrates the complete end-to-end pipeline for ingesting streaming
 * data into Hudi tables using Apache Flink. It supports both Copy-on-Write (COW)
 * and Merge-on-Read (MOR) table types, with configurable write operations
 * (INSERT, UPSERT, BULK_INSERT, DELETE).
 *
 * <h2>Pipeline Architecture</h2>
 * <pre>
 *   Source (Kafka/DataGen)
 *       |
 *       v
 *   [Bootstrap] -- Load existing index for upserts
 *       |
 *       v
 *   [Bucket Assignment] -- Route records to file groups
 *       |
 *       v
 *   [Stream Write] -- Buffer, flush, and write to storage
 *       |
 *       v
 *   [Coordinator] -- Commit on checkpoint, schedule services
 *       |
 *       v
 *   [Compaction/Clustering] -- Async table optimization (optional)
 * </pre>
 *
 * <h2>Usage</h2>
 * <pre>
 *   # Flink SQL (recommended)
 *   flink run -c com.example.hudi.HudiFlinkStreamingWriteJob target/hudi-flink-streaming-write-1.0.0.jar \
 *       --config config/default-pipeline.yaml
 *
 *   # With overrides
 *   flink run ... --table.type MERGE_ON_READ --write.operation INSERT --source.type datagen
 * </pre>
 *
 * @see StreamingWritePipeline
 * @see PipelineConfig
 */
public class HudiFlinkStreamingWriteJob {

    private static final Logger LOG = LoggerFactory.getLogger(HudiFlinkStreamingWriteJob.class);

    public static void main(String[] args) throws Exception {
        LOG.info("=== Apache Hudi Flink Streaming Write Job ===");

        // Step 1: Parse configuration from CLI args and config file
        LOG.info("Step 1/6: Parsing pipeline configuration...");
        PipelineConfig config = PipelineConfig.fromArgs(args);
        LOG.info("Configuration loaded: table={}, type={}, operation={}",
                config.getTableName(), config.getTableType(), config.getWriteOperation());

        // Step 2-6: Build and execute the streaming write pipeline
        StreamingWritePipeline pipeline = new StreamingWritePipeline(config);
        pipeline.execute();
    }
}
