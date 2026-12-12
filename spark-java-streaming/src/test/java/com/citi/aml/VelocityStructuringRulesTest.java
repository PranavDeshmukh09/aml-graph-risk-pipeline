package com.citi.aml;

import com.citi.aml.rules.VelocityStructuringRules;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class VelocityStructuringRulesTest {

    private static SparkSession spark;

    private static final StructType RAW_KAFKA_SCHEMA = new StructType()
            .add("topic", DataTypes.StringType, false)
            .add("partition", DataTypes.IntegerType, false)
            .add("offset", DataTypes.LongType, false)
            .add("value", DataTypes.StringType, false);

    @BeforeAll
    static void setUp() {
        spark = SparkSession.builder()
                .appName("VelocityStructuringRulesTest")
                .master("local[2]")
                .config("spark.sql.shuffle.partitions", "2")
                .config("spark.sql.adaptive.enabled", "true")
                .config("spark.ui.enabled", "false")
                .getOrCreate();
    }

    @AfterAll
    static void tearDown() {
        if (spark != null) {
            spark.stop();
        }
    }

    private Dataset<Row> buildRawDf(List<String> payloads) {
        List<Row> rows = new ArrayList<>();
        for (int i = 0; i < payloads.size(); i++) {
            rows.add(RowFactory.create("transactions.raw", 0, (long) i, payloads.get(i)));
        }
        return spark.createDataFrame(rows, RAW_KAFKA_SCHEMA);
    }

    private String jsonTx(String id, String src, String dst, double amount, String channel, String ts) {
        return String.format(
                "{\"transaction_id\":\"%s\",\"source_account_id\":\"%s\","
                        + "\"target_account_id\":\"%s\",\"amount\":%.2f,"
                        + "\"currency\":\"USD\",\"channel\":\"%s\","
                        + "\"country_code\":\"US\",\"event_timestamp\":\"%s\"}",
                id, src, dst, amount, channel, ts);
    }

    @Test
    void filtersInvalidAndNegativeTransactions() {
        List<String> payloads = List.of(
                jsonTx("TX-1", "ACC-1001", "ACC-1002", 1500.00, "WIRE", "2026-12-12T10:00:00.000Z"),
                jsonTx("TX-2", "ACC-1001", "ACC-1002", -200.00, "WIRE", "2026-12-12T10:00:10.000Z"),
                "{\"malformed_json\":true}"
        );

        Dataset<Row> parsed = VelocityStructuringRules.parseAndFilterTransactions(buildRawDf(payloads));
        assertEquals(1L, parsed.count());
        assertEquals("TX-1", parsed.first().getAs("transaction_id"));
    }

    @Test
    void detectsStructuringBurstBelowReportingThreshold() {
        List<String> payloads = List.of(
                jsonTx("TX-S1", "ACC-1001", "ACC-1002", 9250.00, "CASH_DEPOSIT", "2026-12-12T10:01:00.000Z"),
                jsonTx("TX-S2", "ACC-1001", "ACC-1003", 9400.00, "CASH_DEPOSIT", "2026-12-12T10:01:15.000Z"),
                jsonTx("TX-S3", "ACC-1001", "ACC-1004", 9800.00, "CASH_DEPOSIT", "2026-12-12T10:01:30.000Z"),
                jsonTx("TX-S4", "ACC-1001", "ACC-1006", 9100.00, "CASH_DEPOSIT", "2026-12-12T10:01:45.000Z")
        );

        Dataset<Row> parsed = VelocityStructuringRules.parseAndFilterTransactions(buildRawDf(payloads));
        Dataset<Row> alerts = VelocityStructuringRules.detectStructuring(
                parsed, "2 minutes", "5 minutes", "5 minutes", 8000.0, 9999.99, 3);

        List<Row> rows = alerts.collectAsList();
        assertEquals(1, rows.size());
        Row alert = rows.get(0);
        assertEquals("ACC-1001", alert.getAs("account_id"));
        assertEquals(VelocityStructuringRules.RULE_STRUCTURING, alert.getAs("rule_id"));
        assertEquals(4, (int) alert.getAs("tx_count"));
        assertTrue(((Number) alert.getAs("risk_score")).doubleValue() >= 80.0);
    }

    @Test
    void ignoresNormalBelowMinimumCount() {
        List<String> payloads = List.of(
                jsonTx("TX-N1", "ACC-1004", "ACC-1006", 9100.00, "WIRE", "2026-12-12T10:02:00.000Z"),
                jsonTx("TX-N2", "ACC-1004", "ACC-1008", 9200.00, "WIRE", "2026-12-12T10:02:20.000Z")
        );

        Dataset<Row> parsed = VelocityStructuringRules.parseAndFilterTransactions(buildRawDf(payloads));
        Dataset<Row> alerts = VelocityStructuringRules.detectStructuring(
                parsed, "2 minutes", "5 minutes", "5 minutes", 8000.0, 9999.99, 3);

        assertEquals(0L, alerts.count());
    }

    @Test
    void detectsVelocitySpikeAcrossRapidTransfers() {
        List<String> payloads = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            payloads.add(jsonTx(
                    "TX-V" + i,
                    "ACC-1005",
                    "ACC-100" + ((i % 4) + 1),
                    4200.00,
                    "WIRE",
                    String.format("2026-12-12T10:05:%02d.000Z", i * 5)));
        }

        Dataset<Row> parsed = VelocityStructuringRules.parseAndFilterTransactions(buildRawDf(payloads));
        Dataset<Row> alerts = VelocityStructuringRules.detectVelocitySpikes(
                parsed, "2 minutes", "5 minutes", "5 minutes", 7, 20000.0);

        List<Row> rows = alerts.collectAsList();
        assertEquals(1, rows.size());
        Row alert = rows.get(0);
        assertEquals("ACC-1005", alert.getAs("account_id"));
        assertEquals(VelocityStructuringRules.RULE_VELOCITY, alert.getAs("rule_id"));
        assertEquals(8, (int) alert.getAs("tx_count"));
        assertEquals(33600.0, ((Number) alert.getAs("total_amount")).doubleValue(), 0.01);
    }
}
