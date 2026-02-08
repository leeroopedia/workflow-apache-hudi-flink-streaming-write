package com.example.hudi.pipeline.steps;

import com.example.hudi.config.PipelineConfig;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Step 1: Configure the Flink streaming execution environment.
 *
 * <p>This step mirrors what {@code HoodieFlinkStreamer.main()} does internally:
 * <ul>
 *   <li>Create a {@link StreamExecutionEnvironment} with appropriate parallelism</li>
 *   <li>Enable checkpointing with exactly-once semantics</li>
 *   <li>Set max concurrent checkpoints to 1 (required by Hudi)</li>
 *   <li>Configure checkpoint timeout and minimum pause</li>
 * </ul>
 *
 * <h2>Why Checkpointing Matters for Hudi</h2>
 * <p>Hudi's Flink integration uses Flink checkpoints to trigger commits:
 * <ul>
 *   <li>Each completed checkpoint = one Hudi commit on the timeline</li>
 *   <li>The {@code StreamWriteOperatorCoordinator} starts a new instant at checkpoint start</li>
 *   <li>Write tasks flush their buffers during checkpoint barrier processing</li>
 *   <li>The coordinator commits the instant when all tasks report success</li>
 * </ul>
 *
 * <p>Therefore, the checkpoint interval directly controls the commit frequency.
 * A 30-second interval means a new commit every ~30 seconds.
 *
 * <h2>Source Reference</h2>
 * <p>Based on {@code HoodieFlinkStreamer.java:L49-117} and
 * {@code StreamerUtil.initTableIfNotExists()} from the Apache Hudi codebase.
 *
 * @see org.apache.flink.streaming.api.environment.StreamExecutionEnvironment
 */
public class Step1_ConfigureFlinkEnvironment {

    private static final Logger LOG = LoggerFactory.getLogger(Step1_ConfigureFlinkEnvironment.class);

    /**
     * Configure and return a Flink StreamExecutionEnvironment with Hudi-compatible settings.
     *
     * @param config pipeline configuration
     * @return configured execution environment
     */
    public static StreamExecutionEnvironment configure(PipelineConfig config) {
        Configuration flinkConf = new Configuration();
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(flinkConf);

        // Set default parallelism
        env.setParallelism(config.getParallelism());
        LOG.info("Parallelism set to {}", config.getParallelism());

        // Enable checkpointing - this is what triggers Hudi commits
        env.enableCheckpointing(config.getCheckpointIntervalMs(), CheckpointingMode.EXACTLY_ONCE);
        LOG.info("Checkpointing enabled: interval={}ms, mode=EXACTLY_ONCE",
                config.getCheckpointIntervalMs());

        // Configure checkpoint behavior
        CheckpointConfig cpConfig = env.getCheckpointConfig();

        // CRITICAL: Hudi requires max 1 concurrent checkpoint
        // The StreamWriteOperatorCoordinator manages one instant at a time,
        // so overlapping checkpoints would cause commit conflicts.
        cpConfig.setMaxConcurrentCheckpoints(1);

        // Checkpoint timeout - how long before a checkpoint is considered failed
        cpConfig.setCheckpointTimeout(config.getCheckpointTimeoutMs());
        LOG.info("Checkpoint timeout: {}ms", config.getCheckpointTimeoutMs());

        // Minimum pause between checkpoints - prevents checkpoint storms
        cpConfig.setMinPauseBetweenCheckpoints(5000);

        // Retain checkpoints on cancellation for manual recovery
        cpConfig.setExternalizedCheckpointCleanup(
                CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);

        LOG.info("Flink environment configured successfully");
        return env;
    }
}
