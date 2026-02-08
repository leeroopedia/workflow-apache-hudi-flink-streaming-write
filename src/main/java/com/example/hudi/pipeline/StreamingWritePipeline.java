package com.example.hudi.pipeline;

import com.example.hudi.config.PipelineConfig;
import com.example.hudi.pipeline.steps.Step1_ConfigureFlinkEnvironment;
import com.example.hudi.pipeline.steps.Step2_DefineHudiTableSchema;
import com.example.hudi.pipeline.steps.Step3_ConfigureWriteOperation;
import com.example.hudi.pipeline.steps.Step4_ConfigureBucketAssignment;
import com.example.hudi.pipeline.steps.Step5_ExecuteStreamingWrite;
import com.example.hudi.pipeline.steps.Step6_VerifyWriteResults;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Orchestrates the 6-step Hudi Flink streaming write pipeline.
 *
 * <p>This class wires together the complete streaming write pipeline, following
 * the same architecture as Apache Hudi's internal implementation:
 *
 * <pre>
 * Step 1: Configure Flink Environment
 *     - Set up StreamExecutionEnvironment
 *     - Enable checkpointing (triggers Hudi commits)
 *     - Configure state backend and restart strategy
 *
 * Step 2: Define Hudi Table Schema
 *     - Create Hudi table via Flink SQL DDL
 *     - HoodieTableFactory validates and enriches configuration
 *     - Avro schema inferred from DDL column types
 *
 * Step 3: Configure Write Operation
 *     - Select operation type (INSERT/UPSERT/BULK_INSERT/DELETE)
 *     - OptionsResolver determines pipeline branch (append vs upsert)
 *     - OptionsInference auto-configures task parallelism
 *
 * Step 4: Configure Bucket Assignment
 *     - BucketAssigner routes records to file groups
 *     - Small file handling packs records into undersized files
 *     - Bucket index provides deterministic routing
 *
 * Step 5: Execute Streaming Write
 *     - StreamWriteFunction buffers records between checkpoints
 *     - StreamWriteOperatorCoordinator manages atomic commits
 *     - Compaction/clustering scheduled for MOR tables
 *
 * Step 6: Verify Write Results
 *     - Check Hudi timeline for successful commits
 *     - Validate write status for errors
 *     - Monitor metrics for throughput
 * </pre>
 *
 * <h2>Pipeline Selection</h2>
 * <p>The pipeline varies based on the write operation and index type:
 * <ul>
 *   <li><b>Append mode</b> (INSERT + COW without clustering):
 *       Source -> AppendWriteOperator -> [Clustering] -> [Clean]</li>
 *   <li><b>Upsert mode</b> (UPSERT or INSERT with index):
 *       Source -> Bootstrap -> BucketAssign -> StreamWrite -> [Compaction] -> [Clean]</li>
 *   <li><b>Bucket index</b>:
 *       Source -> BucketPartitioner -> BucketStreamWrite -> [Compaction] -> [Clean]</li>
 * </ul>
 */
public class StreamingWritePipeline {

    private static final Logger LOG = LoggerFactory.getLogger(StreamingWritePipeline.class);

    private final PipelineConfig config;

    public StreamingWritePipeline(PipelineConfig config) {
        this.config = config;
    }

    /**
     * Build and execute the complete streaming write pipeline.
     *
     * @throws Exception if pipeline setup or execution fails
     */
    public void execute() throws Exception {
        LOG.info("Building streaming write pipeline: {}", config);

        // Step 1: Configure Flink Environment
        LOG.info("Step 1/6: Configuring Flink execution environment...");
        StreamExecutionEnvironment env = Step1_ConfigureFlinkEnvironment.configure(config);

        StreamTableEnvironment tableEnv = StreamTableEnvironment.create(
                env, EnvironmentSettings.inStreamingMode());

        // Step 2: Define Hudi Table Schema
        LOG.info("Step 2/6: Defining Hudi table schema...");
        Step2_DefineHudiTableSchema.define(tableEnv, config);

        // Step 3: Configure Write Operation
        LOG.info("Step 3/6: Configuring write operation...");
        Step3_ConfigureWriteOperation.configure(tableEnv, config);

        // Step 4: Configure Bucket Assignment
        LOG.info("Step 4/6: Configuring bucket assignment...");
        Step4_ConfigureBucketAssignment.configure(config);

        // Step 5: Execute Streaming Write
        LOG.info("Step 5/6: Starting streaming write pipeline...");
        Step5_ExecuteStreamingWrite.execute(tableEnv, config);

        // Step 6 is done via monitoring after the job starts
        LOG.info("Step 6/6: Pipeline submitted. Use verification utilities to monitor writes.");
        Step6_VerifyWriteResults.logVerificationInstructions(config);

        // Execute the Flink job
        LOG.info("Executing Flink job: Hudi Streaming Write - {}", config.getTableName());
        env.execute("Hudi Streaming Write - " + config.getTableName());
    }
}
