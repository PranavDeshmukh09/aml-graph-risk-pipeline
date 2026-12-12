"""Unit tests for PySpark batch reconciliation and AML graph ring detection."""

from datetime import datetime, timezone
from pathlib import Path
import sys

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import DoubleType, StringType, StructType, TimestampType

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from batch_reconciliation_etl import (  # noqa: E402
    compute_reconciliation_metrics,
    create_spark_session,
    enrich_and_partition_transactions,
    write_parquet_lakehouse,
)
from graph_ring_detector import (  # noqa: E402
    extract_account_graph_features,
    find_circular_rings_local,
)


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    session = create_spark_session(
        app_name="AMLBatchReconciliationTests",
        master="local[2]",
        extra_configs={"spark.ui.enabled": "false"},
    )
    yield session
    session.stop()


def _sample_transactions_df(spark: SparkSession):
    schema = (
        StructType()
        .add("transaction_id", StringType(), False)
        .add("source_account_id", StringType(), False)
        .add("target_account_id", StringType(), False)
        .add("amount", DoubleType(), False)
        .add("currency", StringType(), False)
        .add("channel", StringType(), False)
        .add("country_code", StringType(), False)
        .add("event_timestamp", TimestampType(), False)
    )
    ts = datetime(2026, 12, 12, 14, 30, 0, tzinfo=timezone.utc)
    rows = [
        ("TX-101", "ACC-1001", "ACC-1002", 5000.0, "USD", "WIRE", "US", ts),
        ("TX-102", "ACC-1002", "ACC-1005", 4900.0, "USD", "SWIFT", "CY", ts),
        ("TX-103", "ACC-1005", "ACC-1001", 4800.0, "USD", "SWIFT", "VG", ts),
    ]
    return spark.createDataFrame(rows, schema)


def _sample_accounts_df(spark: SparkSession):
    schema = (
        StructType()
        .add("account_id", StringType(), False)
        .add("customer_id", StringType(), False)
        .add("account_type", StringType(), False)
        .add("status", StringType(), False)
    )
    rows = [
        ("ACC-1001", "CUST-1001", "CORPORATE", "ACTIVE"),
        ("ACC-1002", "CUST-1002", "OFFSHORE", "ACTIVE"),
        ("ACC-1005", "CUST-1005", "OFFSHORE", "UNDER_REVIEW"),
    ]
    return spark.createDataFrame(rows, schema)


def test_enrich_and_partition_transactions_adds_ymd_and_metadata(spark: SparkSession) -> None:
    tx_df = _sample_transactions_df(spark)
    accounts_df = _sample_accounts_df(spark)

    enriched = enrich_and_partition_transactions(tx_df, accounts_df)
    records = {r["transaction_id"]: r for r in enriched.collect()}

    assert len(records) == 3
    assert records["TX-101"]["source_customer_id"] == "CUST-1001"
    assert records["TX-102"]["source_account_type"] == "OFFSHORE"
    assert records["TX-101"]["year"] == 2026
    assert records["TX-101"]["month"] == "12"
    assert records["TX-101"]["day"] == "12"


def test_compute_reconciliation_metrics_reconciled(spark: SparkSession) -> None:
    tx_df = _sample_transactions_df(spark)
    metrics = compute_reconciliation_metrics(tx_df, tx_df, "2026-12-12")

    assert metrics["status"] == "RECONCILED"
    assert metrics["streaming_tx_count"] == 3
    assert metrics["batch_tx_count"] == 3
    assert metrics["discrepancy_count"] == 0
    assert metrics["streaming_total_amount"] == pytest.approx(14700.0, abs=0.01)


def test_compute_reconciliation_metrics_detects_discrepancy(spark: SparkSession) -> None:
    audit_df = _sample_transactions_df(spark)
    stream_df = audit_df.filter("transaction_id != 'TX-103'")

    metrics = compute_reconciliation_metrics(stream_df, audit_df, "2026-12-12")

    assert metrics["status"] == "DISCREPANCY"
    assert metrics["streaming_tx_count"] == 2
    assert metrics["batch_tx_count"] == 3
    assert metrics["discrepancy_count"] == 1
    assert metrics["batch_total_amount"] == pytest.approx(14700.0, abs=0.01)


def test_write_parquet_lakehouse_creates_ymd_partitions(
    spark: SparkSession, tmp_path: Path
) -> None:
    tx_df = _sample_transactions_df(spark)
    accounts_df = _sample_accounts_df(spark)
    enriched = enrich_and_partition_transactions(tx_df, accounts_df)

    lakehouse_dir = tmp_path / "lakehouse"
    write_parquet_lakehouse(enriched, str(lakehouse_dir))

    partition_dir = lakehouse_dir / "year=2026" / "month=12" / "day=12"
    assert partition_dir.exists()

    read_back = spark.read.parquet(str(lakehouse_dir))
    assert read_back.count() == 3


def test_extract_account_graph_features_and_local_rings(spark: SparkSession) -> None:
    tx_df = _sample_transactions_df(spark)
    features = {r["account_id"]: r for r in extract_account_graph_features(tx_df).collect()}

    assert features["ACC-1002"]["in_degree"] == 1
    assert features["ACC-1002"]["out_degree"] == 1
    assert features["ACC-1002"]["pass_through_ratio"] == pytest.approx(0.98, abs=0.01)

    edges = [
        (r["source_account_id"], r["target_account_id"], r["amount"])
        for r in tx_df.collect()
    ]
    rings = find_circular_rings_local(edges, min_hops=3, max_hops=5)

    assert len(rings) == 1
    assert rings[0]["hop_count"] == 3
    assert rings[0]["total_cycle_volume"] == pytest.approx(14700.0, abs=0.01)
    assert rings[0]["cycle_accounts"][0] == rings[0]["cycle_accounts"][-1]
