"""Nightly PySpark batch reconciliation and Parquet lakehouse archiver."""

import argparse
import json
import logging
import os
import sys
import uuid
from datetime import date, datetime, timezone
from typing import Any, Dict, Optional

import psycopg2
from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructType

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("aml.batch_reconciliation")

RAW_PAYLOAD_SCHEMA = (
    StructType()
    .add("transaction_id", StringType(), False)
    .add("source_account_id", StringType(), False)
    .add("target_account_id", StringType(), False)
    .add("amount", DoubleType(), False)
    .add("currency", StringType(), True)
    .add("channel", StringType(), False)
    .add("country_code", StringType(), True)
    .add("event_timestamp", StringType(), False)
)


def create_spark_session(
    app_name: str = "AMLBatchReconciliationETL",
    master: Optional[str] = None,
    jdbc_jar_path: Optional[str] = None,
    extra_configs: Optional[Dict[str, str]] = None,
) -> SparkSession:
    """Create a SparkSession tuned for adaptive batch execution and Parquet writes."""
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.autoBroadcastJoinThreshold", "10485760")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
    )
    if master:
        builder = builder.master(master)
    if jdbc_jar_path:
        builder = builder.config("spark.jars", jdbc_jar_path)
    if extra_configs:
        for key, value in extra_configs.items():
            builder = builder.config(key, value)
    return builder.getOrCreate()


def enrich_and_partition_transactions(tx_df: DataFrame, accounts_df: DataFrame) -> DataFrame:
    """Join transactions with account metadata via broadcast join and derive Y/M/D partitions."""
    dim_projected = accounts_df.select(
        F.col("account_id").alias("dim_account_id"),
        F.col("customer_id").alias("source_customer_id"),
        F.col("account_type").alias("source_account_type"),
        F.col("status").alias("source_account_status"),
    )

    enriched = tx_df.join(
        F.broadcast(dim_projected),
        tx_df["source_account_id"] == dim_projected["dim_account_id"],
        how="left",
    ).drop("dim_account_id")

    partitioned = (
        enriched.withColumn("year", F.year(F.col("event_timestamp")))
        .withColumn("month", F.format_string("%02d", F.month(F.col("event_timestamp"))))
        .withColumn("day", F.format_string("%02d", F.dayofmonth(F.col("event_timestamp"))))
    )
    return partitioned.repartition("year", "month", "day")


def write_parquet_lakehouse(enriched_df: DataFrame, output_path: str) -> None:
    """Write date-partitioned transaction snapshots to Parquet lakehouse storage."""
    (
        enriched_df.write.mode("overwrite")
        .partitionBy("year", "month", "day")
        .parquet(output_path)
    )


def parse_raw_audit_transactions(audit_df: DataFrame) -> DataFrame:
    """Parse and deduplicate transactions from the raw_transactions_audit JSONB column."""
    return (
        audit_df.select(
            F.from_json(F.col("raw_payload"), RAW_PAYLOAD_SCHEMA).alias("tx")
        )
        .select(
            F.col("tx.transaction_id").alias("transaction_id"),
            F.col("tx.amount").cast("double").alias("amount"),
            F.to_timestamp(F.col("tx.event_timestamp")).alias("event_timestamp"),
        )
        .filter(F.col("transaction_id").isNotNull() & (F.col("amount") > 0))
        .dropDuplicates(["transaction_id"])
    )


def compute_reconciliation_metrics(
    streaming_tx_df: DataFrame,
    audit_tx_df: DataFrame,
    batch_date: str,
) -> Dict[str, Any]:
    """Compare streaming fact_transactions against raw audit records with caching."""
    cached_stream = streaming_tx_df.select(
        "transaction_id",
        F.col("amount").cast("double").alias("amount"),
    ).persist(StorageLevel.MEMORY_AND_DISK)

    cached_audit = audit_tx_df.select(
        "transaction_id",
        F.col("amount").cast("double").alias("amount"),
    ).persist(StorageLevel.MEMORY_AND_DISK)

    try:
        stream_stats = cached_stream.agg(
            F.count("transaction_id").alias("cnt"),
            F.coalesce(F.sum("amount"), F.lit(0.0)).alias("total"),
        ).collect()[0]

        audit_stats = cached_audit.agg(
            F.count("transaction_id").alias("cnt"),
            F.coalesce(F.sum("amount"), F.lit(0.0)).alias("total"),
        ).collect()[0]

        missing_in_stream = cached_audit.join(
            cached_stream, on="transaction_id", how="left_anti"
        ).count()
        extra_in_stream = cached_stream.join(
            cached_audit, on="transaction_id", how="left_anti"
        ).count()
        discrepancy_count = int(missing_in_stream + extra_in_stream)

        streaming_tx_count = int(stream_stats["cnt"])
        batch_tx_count = int(audit_stats["cnt"])
        streaming_total_amount = round(float(stream_stats["total"]), 2)
        batch_total_amount = round(float(audit_stats["total"]), 2)

        amount_diff = abs(streaming_total_amount - batch_total_amount)
        is_reconciled = discrepancy_count == 0 and amount_diff < 0.01

        return {
            "run_id": f"RECON-{batch_date}-{uuid.uuid4().hex[:8].upper()}",
            "batch_date": batch_date,
            "streaming_tx_count": streaming_tx_count,
            "batch_tx_count": batch_tx_count,
            "discrepancy_count": discrepancy_count,
            "streaming_total_amount": streaming_total_amount,
            "batch_total_amount": batch_total_amount,
            "status": "RECONCILED" if is_reconciled else "DISCREPANCY",
        }
    finally:
        cached_stream.unpersist()
        cached_audit.unpersist()


def persist_reconciliation_log(metrics: Dict[str, Any], pg_dsn: str) -> None:
    """Insert batch reconciliation audit summary into PostgreSQL."""
    sql = """
        INSERT INTO batch_reconciliation_log (
            run_id,
            batch_date,
            streaming_tx_count,
            batch_tx_count,
            discrepancy_count,
            streaming_total_amount,
            batch_total_amount,
            status
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (run_id) DO NOTHING
    """
    with psycopg2.connect(pg_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                sql,
                (
                    metrics["run_id"],
                    metrics["batch_date"],
                    metrics["streaming_tx_count"],
                    metrics["batch_tx_count"],
                    metrics["discrepancy_count"],
                    metrics["streaming_total_amount"],
                    metrics["batch_total_amount"],
                    metrics["status"],
                ),
            )
        conn.commit()


def run_batch_reconciliation(
    batch_date: str,
    parquet_path: str,
    jdbc_url: str,
    db_user: str,
    db_password: str,
    pg_dsn: str,
    jdbc_jar_path: Optional[str] = None,
) -> Dict[str, Any]:
    """Execute nightly Parquet archival and streaming-vs-audit reconciliation."""
    spark = create_spark_session(jdbc_jar_path=jdbc_jar_path)
    jdbc_props = {
        "user": db_user,
        "password": db_password,
        "driver": "org.postgresql.Driver",
    }

    try:
        tx_query = (
            f"(SELECT transaction_id, source_account_id, target_account_id, "
            f"amount, currency, channel, country_code, event_timestamp "
            f"FROM fact_transactions "
            f"WHERE DATE(event_timestamp AT TIME ZONE 'UTC') = '{batch_date}') AS tx_day"
        )
        audit_query = (
            f"(SELECT transaction_id, raw_payload::text AS raw_payload "
            f"FROM raw_transactions_audit "
            f"WHERE DATE(ingested_at AT TIME ZONE 'UTC') = '{batch_date}') AS audit_day"
        )

        fact_tx_df = spark.read.jdbc(url=jdbc_url, table=tx_query, properties=jdbc_props)
        accounts_df = spark.read.jdbc(url=jdbc_url, table="dim_account", properties=jdbc_props)
        raw_audit_df = spark.read.jdbc(url=jdbc_url, table=audit_query, properties=jdbc_props)

        enriched_df = enrich_and_partition_transactions(fact_tx_df, accounts_df)
        write_parquet_lakehouse(enriched_df, parquet_path)

        parsed_audit_df = parse_raw_audit_transactions(raw_audit_df)
        metrics = compute_reconciliation_metrics(fact_tx_df, parsed_audit_df, batch_date)
        persist_reconciliation_log(metrics, pg_dsn)

        logger.info("Reconciliation completed: %s", json.dumps(metrics))
        return metrics
    finally:
        spark.stop()


def parse_args() -> argparse.Namespace:
    default_date = datetime.now(timezone.utc).date().isoformat()
    parser = argparse.ArgumentParser(
        description="Run nightly PySpark AML reconciliation and Parquet archival."
    )
    parser.add_argument("--date", default=default_date, help="Target UTC date (YYYY-MM-DD).")
    parser.add_argument(
        "--parquet-path",
        default=os.getenv("AML_PARQUET_PATH", "/opt/spark/data/lakehouse/transactions"),
        help="Destination path for year/month/day partitioned Parquet files.",
    )
    parser.add_argument(
        "--jdbc-url",
        default=os.getenv("POSTGRES_JDBC_URL", "jdbc:postgresql://postgres:5432/aml_warehouse"),
    )
    parser.add_argument("--db-user", default=os.getenv("POSTGRES_USER", "aml_user"))
    parser.add_argument("--db-password", default=os.getenv("POSTGRES_PASSWORD", "aml_password"))
    parser.add_argument(
        "--pg-dsn",
        default=os.getenv(
            "POSTGRES_DSN",
            "dbname=aml_warehouse user=aml_user password=aml_password host=postgres port=5432",
        ),
    )
    parser.add_argument(
        "--jdbc-jar",
        default=os.getenv("POSTGRES_JDBC_JAR", None),
        help="Optional path to PostgreSQL JDBC driver JAR.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    date.fromisoformat(args.date)
    run_batch_reconciliation(
        batch_date=args.date,
        parquet_path=args.parquet_path,
        jdbc_url=args.jdbc_url,
        db_user=args.db_user,
        db_password=args.db_password,
        pg_dsn=args.pg_dsn,
        jdbc_jar_path=args.jdbc_jar,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
