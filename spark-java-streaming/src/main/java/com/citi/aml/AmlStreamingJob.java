package com.citi.aml;

import com.citi.aml.rules.VelocityStructuringRules;
import org.apache.spark.api.java.function.ForeachPartitionFunction;
import org.apache.spark.api.java.function.VoidFunction2;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.OutputMode;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.StreamingQueryException;
import org.apache.spark.sql.streaming.Trigger;
import org.apache.spark.storage.StorageLevel;

import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.Arrays;
import java.util.Properties;
import java.util.concurrent.TimeoutException;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.struct;
import static org.apache.spark.sql.functions.to_json;

/**
 * Spark Structured Streaming entry point for real-time AML transaction monitoring.
 */
public final class AmlStreamingJob {

    private static final String UPSERT_FACT_TX_SQL =
            "INSERT INTO fact_transactions "
                    + "(transaction_id, source_account_id, target_account_id, amount, currency, "
                    + "channel, country_code, event_timestamp) "
                    + "VALUES (?, ?, ?, ?, ?, ?, ?, ?) "
                    + "ON CONFLICT (transaction_id) DO NOTHING";

    private static final String INSERT_RAW_AUDIT_SQL =
            "INSERT INTO raw_transactions_audit "
                    + "(transaction_id, kafka_topic, kafka_partition, kafka_offset, raw_payload) "
                    + "VALUES (?, ?, ?, ?, ?::jsonb)";

    private static final String UPSERT_ALERT_SQL =
            "INSERT INTO fact_aml_alerts "
                    + "(alert_id, account_id, rule_id, severity, risk_score, total_amount, "
                    + "tx_count, window_start, window_end, details, status) "
                    + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?::jsonb, ?) "
                    + "ON CONFLICT (alert_id) DO UPDATE SET "
                    + "severity = EXCLUDED.severity, "
                    + "risk_score = EXCLUDED.risk_score, "
                    + "total_amount = EXCLUDED.total_amount, "
                    + "tx_count = EXCLUDED.tx_count, "
                    + "details = EXCLUDED.details, "
                    + "detected_at = NOW()";

    private AmlStreamingJob() {
    }

    public static void main(String[] args) throws IOException, TimeoutException, StreamingQueryException {
        Properties props = loadConfig();
        boolean availableNow = args.length > 0 && "--once".equalsIgnoreCase(args[0]);

        String kafkaBootstrap = envOrProp("KAFKA_BOOTSTRAP_SERVERS", props, "kafka.bootstrap.servers");
        String rawTopic = envOrProp("KAFKA_RAW_TOPIC", props, "kafka.topic.raw");
        String alertsTopic = envOrProp("KAFKA_ALERTS_TOPIC", props, "kafka.topic.alerts");
        String startingOffsets = envOrProp("KAFKA_STARTING_OFFSETS", props, "kafka.starting.offsets");
        String maxOffsetsPerTrigger = props.getProperty("kafka.max.offsets.per.trigger", "10000");

        String jdbcUrl = envOrProp("POSTGRES_JDBC_URL", props, "postgres.jdbc.url");
        String dbUser = envOrProp("POSTGRES_USER", props, "postgres.user");
        String dbPass = envOrProp("POSTGRES_PASSWORD", props, "postgres.password");

        String checkpointRoot = envOrProp("SPARK_CHECKPOINT_DIR", props, "spark.checkpoint.dir");
        String shufflePartitions = props.getProperty("spark.sql.shuffle.partitions", "8");
        String broadcastThreshold = props.getProperty("spark.sql.autoBroadcastJoinThreshold", "10485760");

        SparkSession spark = SparkSession.builder()
                .appName(props.getProperty("spark.app.name", "AMLRealTimeStreamingPipeline"))
                .config("spark.sql.adaptive.enabled", props.getProperty("spark.sql.adaptive.enabled", "true"))
                .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
                .config("spark.sql.shuffle.partitions", shufflePartitions)
                .config("spark.sql.autoBroadcastJoinThreshold", broadcastThreshold)
                .config("spark.sql.streaming.stopGracefullyOnShutdown", "true")
                .getOrCreate();

        spark.sparkContext().setLogLevel("WARN");

        Dataset<Row> rawKafkaStream = spark.readStream()
                .format("kafka")
                .option("kafka.bootstrap.servers", kafkaBootstrap)
                .option("subscribe", rawTopic)
                .option("startingOffsets", startingOffsets)
                .option("maxOffsetsPerTrigger", maxOffsetsPerTrigger)
                .option("failOnDataLoss", "false")
                .load();

        Dataset<Row> parsedTx = VelocityStructuringRules.parseAndFilterTransactions(rawKafkaStream);

        Trigger trigger = availableNow ? Trigger.AvailableNow() : Trigger.ProcessingTime("5 seconds");

        StreamingQuery factQuery = parsedTx.writeStream()
                .queryName("raw-transactions-sink")
                .outputMode(OutputMode.Append())
                .trigger(trigger)
                .option("checkpointLocation", checkpointRoot + "/facts")
                .foreachBatch((VoidFunction2<Dataset<Row>, Long>) (batchDf, batchId) ->
                        writeTransactionsBatch(batchDf, jdbcUrl, dbUser, dbPass))
                .start();

        String watermarkDelay = props.getProperty("aml.watermark.delay", "2 minutes");
        String windowDuration = props.getProperty("aml.window.duration", "5 minutes");
        String slideDuration = props.getProperty("aml.window.slide", "1 minute");

        Dataset<Row> structuringAlerts = VelocityStructuringRules.detectStructuring(
                parsedTx,
                watermarkDelay,
                windowDuration,
                slideDuration,
                Double.parseDouble(props.getProperty("aml.structuring.min.amount", "8000.0")),
                Double.parseDouble(props.getProperty("aml.structuring.max.amount", "9999.99")),
                Long.parseLong(props.getProperty("aml.structuring.min.tx.count", "3")));

        Dataset<Row> velocityAlerts = VelocityStructuringRules.detectVelocitySpikes(
                parsedTx,
                watermarkDelay,
                windowDuration,
                slideDuration,
                Long.parseLong(props.getProperty("aml.velocity.min.tx.count", "7")),
                Double.parseDouble(props.getProperty("aml.velocity.min.total.amount", "20000.0")));

        StreamingQuery structuringQuery = startAlertSink(
                structuringAlerts,
                "structuring-alerts-sink",
                checkpointRoot + "/structuring",
                trigger,
                kafkaBootstrap,
                alertsTopic,
                jdbcUrl,
                dbUser,
                dbPass);

        StreamingQuery velocityQuery = startAlertSink(
                velocityAlerts,
                "velocity-alerts-sink",
                checkpointRoot + "/velocity",
                trigger,
                kafkaBootstrap,
                alertsTopic,
                jdbcUrl,
                dbUser,
                dbPass);

        if (availableNow) {
            factQuery.awaitTermination();
            structuringQuery.awaitTermination();
            velocityQuery.awaitTermination();
        } else {
            spark.streams().awaitAnyTermination();
        }
    }

    private static StreamingQuery startAlertSink(
            Dataset<Row> alertStream,
            String queryName,
            String checkpointLocation,
            Trigger trigger,
            String kafkaBootstrap,
            String alertsTopic,
            String jdbcUrl,
            String dbUser,
            String dbPass) throws TimeoutException {

        return alertStream.writeStream()
                .queryName(queryName)
                .outputMode(OutputMode.Update())
                .trigger(trigger)
                .option("checkpointLocation", checkpointLocation)
                .foreachBatch((VoidFunction2<Dataset<Row>, Long>) (batchDf, batchId) -> writeAlertsBatch(
                        batchDf,
                        kafkaBootstrap,
                        alertsTopic,
                        jdbcUrl,
                        dbUser,
                        dbPass))
                .start();
    }

    private static void writeTransactionsBatch(
            Dataset<Row> batchDf,
            String jdbcUrl,
            String dbUser,
            String dbPass) {

        Dataset<Row> cached = batchDf.persist(StorageLevel.MEMORY_AND_DISK());
        try {
            if (cached.isEmpty()) {
                return;
            }
            cached.foreachPartition((ForeachPartitionFunction<Row>) rows -> {
                try (Connection conn = DriverManager.getConnection(jdbcUrl, dbUser, dbPass)) {
                    conn.setAutoCommit(false);
                    try (PreparedStatement txStmt = conn.prepareStatement(UPSERT_FACT_TX_SQL);
                         PreparedStatement auditStmt = conn.prepareStatement(INSERT_RAW_AUDIT_SQL)) {
                        int count = 0;
                        while (rows.hasNext()) {
                            Row r = rows.next();
                            txStmt.setString(1, r.getAs("transaction_id"));
                            txStmt.setString(2, r.getAs("source_account_id"));
                            txStmt.setString(3, r.getAs("target_account_id"));
                            txStmt.setBigDecimal(4, BigDecimal.valueOf(((Number) r.getAs("amount")).doubleValue()));
                            txStmt.setString(5, r.getAs("currency"));
                            txStmt.setString(6, r.getAs("channel"));
                            txStmt.setString(7, r.getAs("country_code"));
                            txStmt.setTimestamp(8, (Timestamp) r.getAs("event_timestamp"));
                            txStmt.addBatch();

                            auditStmt.setString(1, r.getAs("transaction_id"));
                            auditStmt.setString(2, r.getAs("kafka_topic"));
                            auditStmt.setInt(3, ((Number) r.getAs("kafka_partition")).intValue());
                            auditStmt.setLong(4, ((Number) r.getAs("kafka_offset")).longValue());
                            auditStmt.setString(5, r.getAs("raw_payload"));
                            auditStmt.addBatch();

                            count++;
                            if (count % 500 == 0) {
                                txStmt.executeBatch();
                                auditStmt.executeBatch();
                            }
                        }
                        txStmt.executeBatch();
                        auditStmt.executeBatch();
                        conn.commit();
                    } catch (SQLException ex) {
                        conn.rollback();
                        throw ex;
                    }
                }
            });
        } finally {
            cached.unpersist();
        }
    }

    private static void writeAlertsBatch(
            Dataset<Row> batchDf,
            String kafkaBootstrap,
            String alertsTopic,
            String jdbcUrl,
            String dbUser,
            String dbPass) {

        Dataset<Row> cached = batchDf.persist(StorageLevel.MEMORY_AND_DISK());
        try {
            if (cached.isEmpty()) {
                return;
            }
            Column[] allCols = Arrays.stream(cached.columns())
                    .map(org.apache.spark.sql.functions::col)
                    .toArray(Column[]::new);

            cached.select(
                    col("account_id").alias("key"),
                    to_json(struct(allCols)).alias("value"))
                    .write()
                    .format("kafka")
                    .option("kafka.bootstrap.servers", kafkaBootstrap)
                    .option("topic", alertsTopic)
                    .save();

            cached.foreachPartition((ForeachPartitionFunction<Row>) rows -> {
                try (Connection conn = DriverManager.getConnection(jdbcUrl, dbUser, dbPass)) {
                    conn.setAutoCommit(false);
                    try (PreparedStatement stmt = conn.prepareStatement(UPSERT_ALERT_SQL)) {
                        int count = 0;
                        while (rows.hasNext()) {
                            Row r = rows.next();
                            stmt.setString(1, r.getAs("alert_id"));
                            stmt.setString(2, r.getAs("account_id"));
                            stmt.setString(3, r.getAs("rule_id"));
                            stmt.setString(4, r.getAs("severity"));
                            stmt.setBigDecimal(5, BigDecimal.valueOf(((Number) r.getAs("risk_score")).doubleValue()));
                            stmt.setBigDecimal(6, BigDecimal.valueOf(((Number) r.getAs("total_amount")).doubleValue()));
                            stmt.setInt(7, ((Number) r.getAs("tx_count")).intValue());
                            stmt.setTimestamp(8, (Timestamp) r.getAs("window_start"));
                            stmt.setTimestamp(9, (Timestamp) r.getAs("window_end"));
                            stmt.setString(10, r.getAs("details"));
                            stmt.setString(11, r.getAs("status"));
                            stmt.addBatch();
                            count++;
                            if (count % 200 == 0) {
                                stmt.executeBatch();
                            }
                        }
                        stmt.executeBatch();
                        conn.commit();
                    } catch (SQLException ex) {
                        conn.rollback();
                        throw ex;
                    }
                }
            });
        } finally {
            cached.unpersist();
        }
    }

    private static Properties loadConfig() throws IOException {
        Properties props = new Properties();
        try (InputStream in = AmlStreamingJob.class.getClassLoader()
                .getResourceAsStream("application.properties")) {
            if (in != null) {
                props.load(in);
            }
        }
        return props;
    }

    private static String envOrProp(String envKey, Properties props, String propKey) {
        String envVal = System.getenv(envKey);
        if (envVal != null && !envVal.isBlank()) {
            return envVal;
        }
        return props.getProperty(propKey);
    }
}
