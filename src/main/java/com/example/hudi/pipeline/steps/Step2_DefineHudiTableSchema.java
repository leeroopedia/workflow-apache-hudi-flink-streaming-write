package com.example.hudi.pipeline.steps;

import com.example.hudi.config.PipelineConfig;
import com.example.hudi.schema.HudiTableSchema;

import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Step 2: Define the Hudi table schema via Flink SQL DDL.
 *
 * <p>This step creates the Hudi table in Flink's catalog by executing a
 * CREATE TABLE DDL statement. Under the hood, Flink discovers the Hudi connector
 * and calls {@code HoodieTableFactory.createDynamicTableSink()}, which:
 *
 * <ol>
 *   <li>Validates the table path is not empty</li>
 *   <li>Loads existing table metadata (hoodie.properties) if the table already exists</li>
 *   <li>Validates table type (COPY_ON_WRITE or MERGE_ON_READ)</li>
 *   <li>Resolves record key fields from PRIMARY KEY or connector options</li>
 *   <li>Resolves partition fields from PARTITIONED BY or connector options</li>
 *   <li>Selects the key generator:
 *       <ul>
 *         <li>{@code NonpartitionedAvroKeyGenerator} for non-partitioned tables</li>
 *         <li>{@code TimestampBasedAvroKeyGenerator} for datetime partitions</li>
 *         <li>{@code ComplexAvroKeyGenerator} for composite keys</li>
 *       </ul>
 *   </li>
 *   <li>Infers the Avro schema from the Flink RowType</li>
 *   <li>Returns a configured {@code HoodieTableSink}</li>
 * </ol>
 *
 * <h2>Schema Requirements</h2>
 * <ul>
 *   <li><b>Record key</b> - uniquely identifies each row; required for UPSERT</li>
 *   <li><b>Precombine field</b> - resolves duplicates; the record with the highest
 *       precombine value wins during deduplication</li>
 *   <li><b>Partition field</b> - optional; controls physical data layout on storage</li>
 * </ul>
 *
 * <h2>Source Reference</h2>
 * <p>Based on {@code HoodieTableFactory.java:L98-109} and
 * {@code TestHoodieTableFactory.java} from the Apache Hudi codebase.
 *
 * @see HudiTableSchema
 */
public class Step2_DefineHudiTableSchema {

    private static final Logger LOG = LoggerFactory.getLogger(Step2_DefineHudiTableSchema.class);

    /**
     * Create the Hudi table in Flink's catalog.
     *
     * @param tableEnv Flink table environment
     * @param config pipeline configuration
     */
    public static void define(StreamTableEnvironment tableEnv, PipelineConfig config) {
        HudiTableSchema schema = new HudiTableSchema(config);

        // Execute the CREATE TABLE DDL
        String ddl = schema.toCreateTableDDL();
        LOG.info("Creating Hudi table via DDL...");
        tableEnv.executeSql(ddl);

        LOG.info("Hudi table '{}' created successfully", schema.getTableName());
        LOG.info("  Table type:    {}", schema.getTableType());
        LOG.info("  Storage path:  {}", schema.getTablePath());
        LOG.info("  Record key:    {}", schema.getRecordKeyField());
        LOG.info("  Precombine:    {}", schema.getPrecombineField());
        LOG.info("  Partition:     {}", schema.getPartitionField());
    }
}
