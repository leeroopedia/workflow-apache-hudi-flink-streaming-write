package com.example.hudi.pipeline.steps;

import com.example.hudi.config.PipelineConfig;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Step 6: Verify write results by inspecting the Hudi timeline and data.
 *
 * <p>After the streaming write pipeline starts, verification can be done by:
 * <ol>
 *   <li>Checking the Hudi timeline for successful commits</li>
 *   <li>Validating write status for errors (fail-fast mode)</li>
 *   <li>Querying the table to verify data integrity</li>
 *   <li>Monitoring Flink metrics for throughput</li>
 * </ol>
 *
 * <h2>Timeline Inspection</h2>
 * <p>The {@code .hoodie} directory contains the Hudi timeline with instant metadata.
 * Each successful commit creates:
 * <ul>
 *   <li>{@code [instant].commit.requested} - instant was requested</li>
 *   <li>{@code [instant].inflight} - write is in progress</li>
 *   <li>{@code [instant].commit} - write completed successfully</li>
 * </ul>
 *
 * <h2>Write Status Validation</h2>
 * <p>{@code StreamerUtil.validateWriteStatus()} checks the {@code List<WriteStatus>}
 * returned by each write task. If any status contains errors and the
 * {@code WRITE_FAIL_FAST} flag is enabled, it throws a {@code HoodieException}.
 *
 * <h2>Data Validation</h2>
 * <p>After commits appear on the timeline, query the table using:
 * <ul>
 *   <li>Flink SQL: {@code SELECT * FROM events LIMIT 10}</li>
 *   <li>Spark: {@code spark.read.format("hudi").load(path)}</li>
 *   <li>Hudi CLI: {@code hudi-cli.sh -> connect --path <table_path>}</li>
 * </ul>
 *
 * <h2>Source Reference</h2>
 * <p>Based on:
 * <ul>
 *   <li>{@code StreamerUtil.validateWriteStatus()} - error checking</li>
 *   <li>{@code StreamerUtil.haveSuccessfulCommits()} - timeline verification</li>
 *   <li>{@code HoodieTimeline.filterCompletedInstants()} - commit filtering</li>
 * </ul>
 */
public class Step6_VerifyWriteResults {

    private static final Logger LOG = LoggerFactory.getLogger(Step6_VerifyWriteResults.class);

    /**
     * Log instructions for verifying that the streaming write pipeline is working.
     *
     * @param config pipeline configuration
     */
    public static void logVerificationInstructions(PipelineConfig config) {
        String tablePath = config.getTablePath();

        LOG.info("========================================");
        LOG.info("  VERIFICATION INSTRUCTIONS");
        LOG.info("========================================");
        LOG.info("");
        LOG.info("1. Check Hudi timeline for commits:");
        LOG.info("   ls {}/.hoodie/*.commit", tablePath);
        LOG.info("");
        LOG.info("2. Count completed commits:");
        LOG.info("   ls {}/.hoodie/*.commit | wc -l", tablePath);
        LOG.info("");
        LOG.info("3. Query data via Flink SQL:");
        LOG.info("   SELECT count(*) FROM {};", config.getTableName());
        LOG.info("");
        LOG.info("4. Check partition structure:");
        LOG.info("   ls {}/*/", tablePath);
        LOG.info("");
        LOG.info("5. Monitor Flink metrics:");
        LOG.info("   - Flink Web UI: http://localhost:8081");
        LOG.info("   - Check 'Checkpoints' tab for commit frequency");
        LOG.info("   - Check 'Metrics' tab for throughput");
        LOG.info("");
        LOG.info("6. Expected commit frequency: ~{}ms",
                config.getCheckpointIntervalMs());
        LOG.info("   (one Hudi commit per completed Flink checkpoint)");
        LOG.info("========================================");
    }
}
