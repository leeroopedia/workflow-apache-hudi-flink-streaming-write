package com.example.hudi.schema;

import com.example.hudi.config.PipelineConfig;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Defines and manages the Hudi table schema for the streaming write pipeline.
 *
 * <p>In Hudi's Flink integration, the table schema serves three roles:
 * <ol>
 *   <li><b>Record structure</b> - column names, types, and nullability</li>
 *   <li><b>Key configuration</b> - record key, precombine field, partition path</li>
 *   <li><b>Avro schema</b> - inferred from the Flink RowType for storage</li>
 * </ol>
 *
 * <h2>How Hudi Uses the Schema</h2>
 * <p>When you create a table via {@code HoodieTableFactory.createDynamicTableSink()},
 * the factory:
 * <ul>
 *   <li>Extracts the schema from the Flink DDL or Table API definition</li>
 *   <li>Validates that record key fields exist in the schema</li>
 *   <li>Infers the Avro schema from the Flink RowType</li>
 *   <li>Selects the appropriate key generator based on partition configuration</li>
 * </ul>
 *
 * <h2>Example DDL</h2>
 * <pre>{@code
 * CREATE TABLE events (
 *     uuid        STRING PRIMARY KEY NOT ENFORCED,
 *     name        STRING,
 *     age         INT,
 *     ts          TIMESTAMP(3),
 *     partition   STRING
 * ) PARTITIONED BY (partition)
 * WITH (
 *     'connector'   = 'hudi',
 *     'path'        = 'file:///tmp/hudi/events',
 *     'table.type'  = 'COPY_ON_WRITE'
 * );
 * }</pre>
 *
 * @see <a href="https://hudi.apache.org/docs/flink-quick-start-guide">Hudi Flink Guide</a>
 */
public class HudiTableSchema {

    private static final Logger LOG = LoggerFactory.getLogger(HudiTableSchema.class);

    private final String tableName;
    private final String tableType;
    private final String tablePath;
    private final String recordKeyField;
    private final String precombineField;
    private final String partitionField;

    /**
     * Column definitions for the default demo schema.
     * Each entry is {name, Flink SQL type, description}.
     */
    public static final String[][] DEFAULT_COLUMNS = {
            {"uuid",      "STRING",       "Unique record identifier (record key)"},
            {"name",      "STRING",       "User or entity name"},
            {"age",       "INT",          "Numeric attribute"},
            {"ts",        "BIGINT",       "Event timestamp in millis (precombine field)"},
            {"partition", "STRING",       "Partition path value"},
    };

    public HudiTableSchema(PipelineConfig config) {
        this.tableName = config.getTableName();
        this.tableType = config.getTableType();
        this.tablePath = config.getTablePath();
        this.recordKeyField = config.getRecordKey();
        this.precombineField = config.getPrecombineField();
        this.partitionField = config.getPartitionField();
    }

    /**
     * Generate the Flink SQL DDL CREATE TABLE statement for this schema.
     *
     * <p>This mirrors what {@code HoodieTableFactory.createDynamicTableSink()} expects:
     * the DDL defines the schema, primary key, partition fields, and Hudi connector options.
     *
     * @return complete CREATE TABLE DDL string
     */
    public String toCreateTableDDL() {
        StringBuilder ddl = new StringBuilder();
        ddl.append("CREATE TABLE ").append(tableName).append(" (\n");

        // Column definitions
        for (int i = 0; i < DEFAULT_COLUMNS.length; i++) {
            String colName = DEFAULT_COLUMNS[i][0];
            String colType = DEFAULT_COLUMNS[i][1];
            ddl.append("    ").append(colName).append(" ").append(colType);
            if (colName.equals(recordKeyField)) {
                ddl.append(" PRIMARY KEY NOT ENFORCED");
            }
            if (i < DEFAULT_COLUMNS.length - 1) {
                ddl.append(",");
            }
            ddl.append("\n");
        }

        ddl.append(")");

        // Partition clause
        if (partitionField != null && !partitionField.isEmpty()) {
            ddl.append(" PARTITIONED BY (").append(partitionField).append(")");
        }

        // Connector options
        ddl.append("\nWITH (\n");
        ddl.append("    'connector'                                = 'hudi',\n");
        ddl.append("    'path'                                     = '").append(tablePath).append("',\n");
        ddl.append("    'table.type'                               = '").append(tableType).append("',\n");
        ddl.append("    'hoodie.datasource.write.recordkey.field'  = '").append(recordKeyField).append("',\n");
        ddl.append("    'hoodie.datasource.write.precombine.field' = '").append(precombineField).append("'\n");
        ddl.append(")");

        String result = ddl.toString();
        LOG.info("Generated DDL:\n{}", result);
        return result;
    }

    /**
     * Generate the Flink SQL INSERT statement for reading from a source and
     * writing into this Hudi table.
     *
     * @param sourceTable name of the source table (e.g., Kafka, DataGen)
     * @return INSERT INTO ... SELECT ... statement
     */
    public String toInsertDML(String sourceTable) {
        StringBuilder dml = new StringBuilder();
        dml.append("INSERT INTO ").append(tableName).append("\n");
        dml.append("SELECT ");

        for (int i = 0; i < DEFAULT_COLUMNS.length; i++) {
            dml.append(DEFAULT_COLUMNS[i][0]);
            if (i < DEFAULT_COLUMNS.length - 1) {
                dml.append(", ");
            }
        }

        dml.append("\nFROM ").append(sourceTable);
        return dml.toString();
    }

    // --- Getters ---

    public String getTableName() { return tableName; }
    public String getTableType() { return tableType; }
    public String getTablePath() { return tablePath; }
    public String getRecordKeyField() { return recordKeyField; }
    public String getPrecombineField() { return precombineField; }
    public String getPartitionField() { return partitionField; }
}
