package com.citi.aml.rules;

import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

import static org.apache.spark.sql.functions.approx_count_distinct;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.concat_ws;
import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.from_json;
import static org.apache.spark.sql.functions.least;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.round;
import static org.apache.spark.sql.functions.sha2;
import static org.apache.spark.sql.functions.struct;
import static org.apache.spark.sql.functions.sum;
import static org.apache.spark.sql.functions.to_json;
import static org.apache.spark.sql.functions.to_timestamp;
import static org.apache.spark.sql.functions.when;
import static org.apache.spark.sql.functions.window;

/**
 * Spark SQL stateful detection rules for structuring/smurfing and velocity spikes.
 */
public final class VelocityStructuringRules {

    public static final String RULE_STRUCTURING = "STRUCTURING_SMURFING";
    public static final String RULE_VELOCITY = "VELOCITY_SPIKE";

    private VelocityStructuringRules() {
    }

    public static StructType transactionJsonSchema() {
        return new StructType()
                .add("transaction_id", DataTypes.StringType, false)
                .add("source_account_id", DataTypes.StringType, false)
                .add("target_account_id", DataTypes.StringType, false)
                .add("amount", DataTypes.DoubleType, false)
                .add("currency", DataTypes.StringType, true)
                .add("channel", DataTypes.StringType, false)
                .add("country_code", DataTypes.StringType, true)
                .add("event_timestamp", DataTypes.StringType, false)
                .add("pattern_label", DataTypes.StringType, true);
    }

    /**
     * Parses raw Kafka JSON payloads into validated, timestamped transaction records.
     */
    public static Dataset<Row> parseAndFilterTransactions(Dataset<Row> rawKafkaDf) {
        Dataset<Row> parsed = rawKafkaDf
                .select(
                        col("topic").alias("kafka_topic"),
                        col("partition").alias("kafka_partition"),
                        col("offset").alias("kafka_offset"),
                        col("value").cast(DataTypes.StringType).alias("raw_payload"),
                        from_json(col("value").cast(DataTypes.StringType), transactionJsonSchema())
                                .alias("tx"))
                .select(
                        col("kafka_topic"),
                        col("kafka_partition"),
                        col("kafka_offset"),
                        col("raw_payload"),
                        col("tx.transaction_id").alias("transaction_id"),
                        col("tx.source_account_id").alias("source_account_id"),
                        col("tx.target_account_id").alias("target_account_id"),
                        col("tx.amount").alias("amount"),
                        when(col("tx.currency").isNull(), lit("USD"))
                                .otherwise(col("tx.currency"))
                                .alias("currency"),
                        col("tx.channel").alias("channel"),
                        when(col("tx.country_code").isNull(), lit("US"))
                                .otherwise(col("tx.country_code"))
                                .alias("country_code"),
                        to_timestamp(col("tx.event_timestamp")).alias("event_timestamp"));

        return parsed.filter(
                col("transaction_id").isNotNull()
                        .and(col("source_account_id").isNotNull())
                        .and(col("target_account_id").isNotNull())
                        .and(col("channel").isNotNull())
                        .and(col("amount").gt(0.0))
                        .and(col("event_timestamp").isNotNull()));
    }

    /**
     * Flags accounts splitting transfers just below the $10,000 reporting threshold.
     */
    public static Dataset<Row> detectStructuring(
            Dataset<Row> transactions,
            String watermarkDelay,
            String windowDuration,
            String slideDuration,
            double minAmount,
            double maxAmount,
            long minTxCount) {

        Dataset<Row> aggregated = transactions
                .withWatermark("event_timestamp", watermarkDelay)
                .filter(col("amount").geq(minAmount).and(col("amount").leq(maxAmount)))
                .groupBy(
                        window(col("event_timestamp"), windowDuration, slideDuration),
                        col("source_account_id"))
                .agg(
                        count(col("transaction_id")).cast(DataTypes.IntegerType).alias("tx_count"),
                        round(sum(col("amount")), 2).alias("total_amount"),
                        approx_count_distinct(col("target_account_id")).alias("unique_targets"))
                .filter(col("tx_count").geq(minTxCount));

        Column riskScore = least(
                lit(100.0),
                round(lit(55.0).plus(col("tx_count").multiply(8.5)), 2));

        Column severity = when(riskScore.geq(90.0), lit("CRITICAL"))
                .when(riskScore.geq(75.0), lit("HIGH"))
                .otherwise(lit("MEDIUM"));

        return formatAlerts(aggregated, RULE_STRUCTURING, riskScore, severity);
    }

    /**
     * Flags accounts exhibiting abnormal transfer frequency and cumulative volume spikes.
     */
    public static Dataset<Row> detectVelocitySpikes(
            Dataset<Row> transactions,
            String watermarkDelay,
            String windowDuration,
            String slideDuration,
            long minTxCount,
            double minTotalAmount) {

        Dataset<Row> aggregated = transactions
                .withWatermark("event_timestamp", watermarkDelay)
                .groupBy(
                        window(col("event_timestamp"), windowDuration, slideDuration),
                        col("source_account_id"))
                .agg(
                        count(col("transaction_id")).cast(DataTypes.IntegerType).alias("tx_count"),
                        round(sum(col("amount")), 2).alias("total_amount"),
                        approx_count_distinct(col("target_account_id")).alias("unique_targets"))
                .filter(
                        col("tx_count").geq(minTxCount)
                                .and(col("total_amount").geq(minTotalAmount)));

        Column riskScore = least(
                lit(100.0),
                round(lit(50.0)
                        .plus(col("tx_count").multiply(4.0))
                        .plus(col("total_amount").divide(5000.0)), 2));

        Column severity = when(riskScore.geq(90.0), lit("CRITICAL"))
                .when(riskScore.geq(75.0), lit("HIGH"))
                .otherwise(lit("MEDIUM"));

        return formatAlerts(aggregated, RULE_VELOCITY, riskScore, severity);
    }

    private static Dataset<Row> formatAlerts(
            Dataset<Row> aggregated,
            String ruleId,
            Column riskScore,
            Column severity) {

        Column alertId = sha2(
                concat_ws(
                        "|",
                        lit(ruleId),
                        col("source_account_id"),
                        col("window.start").cast(DataTypes.StringType),
                        col("window.end").cast(DataTypes.StringType)),
                256).substr(1, 32);

        Column detailsJson = to_json(struct(
                lit(ruleId).alias("rule"),
                col("unique_targets"),
                col("tx_count"),
                col("total_amount")));

        return aggregated.select(
                alertId.alias("alert_id"),
                col("source_account_id").alias("account_id"),
                lit(ruleId).alias("rule_id"),
                severity.alias("severity"),
                riskScore.alias("risk_score"),
                col("total_amount"),
                col("tx_count"),
                col("window.start").alias("window_start"),
                col("window.end").alias("window_end"),
                detailsJson.alias("details"),
                lit("OPEN").alias("status"));
    }
}
