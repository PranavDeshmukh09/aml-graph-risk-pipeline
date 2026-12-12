"""PySpark graph feature extraction and Neo4j multi-hop AML ring detector."""

import argparse
import hashlib
import json
import logging
import os
import sys
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Optional, Tuple

import psycopg2
from neo4j import GraphDatabase
from pyspark import StorageLevel
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from batch_reconciliation_etl import create_spark_session

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("aml.graph_ring_detector")


def build_transfer_edges_df(tx_df: DataFrame) -> DataFrame:
    """Aggregate raw transfers into directed account-to-account weighted edges."""
    return tx_df.groupBy("source_account_id", "target_account_id").agg(
        F.count("transaction_id").alias("tx_count"),
        F.round(F.sum(F.col("amount").cast("double")), 2).alias("total_amount"),
        F.max("event_timestamp").alias("latest_timestamp"),
        F.first("transaction_id").alias("sample_transaction_id"),
        F.first("country_code").alias("country_code"),
    )


def extract_account_graph_features(tx_df: DataFrame) -> DataFrame:
    """Compute per-account graph centrality and pass-through flow ratios."""
    cached_tx = tx_df.select(
        "transaction_id",
        "source_account_id",
        "target_account_id",
        F.col("amount").cast("double").alias("amount"),
    ).persist(StorageLevel.MEMORY_AND_DISK)

    try:
        outbound = cached_tx.groupBy(F.col("source_account_id").alias("account_id")).agg(
            F.countDistinct("target_account_id").alias("out_degree"),
            F.count("transaction_id").alias("out_tx_count"),
            F.round(F.sum("amount"), 2).alias("outbound_volume"),
        )

        inbound = cached_tx.groupBy(F.col("target_account_id").alias("account_id")).agg(
            F.countDistinct("source_account_id").alias("in_degree"),
            F.count("transaction_id").alias("in_tx_count"),
            F.round(F.sum("amount"), 2).alias("inbound_volume"),
        )

        combined = (
            outbound.join(inbound, on="account_id", how="full_outer")
            .na.fill(0)
            .withColumn(
                "pass_through_ratio",
                F.when(
                    F.col("inbound_volume") > 0,
                    F.round(
                        F.least(F.col("outbound_volume"), F.col("inbound_volume"))
                        / F.greatest(F.col("outbound_volume"), F.col("inbound_volume")),
                        4,
                    ),
                ).otherwise(F.lit(0.0)),
            )
        )
        return combined
    finally:
        cached_tx.unpersist()


def find_circular_rings_local(
    edges: Iterable[Tuple[str, str, float]],
    min_hops: int = 3,
    max_hops: int = 5,
) -> List[Dict[str, Any]]:
    """Detect canonical simple cycles of length [min_hops, max_hops] in directed edges."""
    adjacency: Dict[str, List[Tuple[str, float]]] = defaultdict(list)
    for src, dst, amount in edges:
        if src != dst:
            adjacency[src].append((dst, float(amount)))

    seen_cycles = set()
    rings: List[Dict[str, Any]] = []

    def dfs(start: str, current: str, path: List[str], volume: float) -> None:
        depth = len(path)
        for nxt, amt in adjacency.get(current, []):
            if nxt == start and min_hops <= depth <= max_hops:
                min_node = min(path)
                min_idx = path.index(min_node)
                canonical = tuple(path[min_idx:] + path[:min_idx])
                if canonical not in seen_cycles:
                    seen_cycles.add(canonical)
                    rings.append(
                        {
                            "origin_account": canonical[0],
                            "cycle_accounts": list(canonical) + [canonical[0]],
                            "hop_count": depth,
                            "total_cycle_volume": round(volume + amt, 2),
                        }
                    )
            elif nxt not in path and depth < max_hops:
                dfs(start, nxt, path + [nxt], volume + amt)

    for node in sorted(adjacency.keys()):
        dfs(node, node, [node], 0.0)

    rings.sort(key=lambda r: r["total_cycle_volume"], reverse=True)
    return rings


def sync_edges_to_neo4j(
    driver: Any,
    edges_rows: List[Dict[str, Any]],
    batch_size: int = 500,
) -> None:
    """Upsert Account nodes and TRANSFERRED_TO relationships into Neo4j."""
    cypher = """
        UNWIND $rows AS row
        MERGE (src:Account {account_id: row.source_account_id})
          ON CREATE SET src.country_code = row.country_code
        MERGE (dst:Account {account_id: row.target_account_id})
        MERGE (src)-[rel:TRANSFERRED_TO {transaction_id: row.sample_transaction_id}]->(dst)
        SET rel.tx_count = row.tx_count,
            rel.total_amount = row.total_amount,
            rel.amount = row.total_amount,
            rel.event_timestamp = row.latest_timestamp
    """
    with driver.session() as session:
        for i in range(0, len(edges_rows), batch_size):
            chunk = edges_rows[i:i + batch_size]
            session.run(cypher, rows=chunk)


def query_neo4j_cycles(
    driver: Any,
    min_hops: int = 3,
    max_hops: int = 5,
    min_cycle_volume: float = 10000.0,
) -> List[Dict[str, Any]]:
    """Query Neo4j for multi-hop circular money laundering rings."""
    cypher = f"""
        MATCH path = (origin:Account)-[rels:TRANSFERRED_TO*{min_hops}..{max_hops}]->(origin)
        WHERE ALL(n IN nodes(path)[1..-1] WHERE n.account_id <> origin.account_id)
        WITH origin,
             [n IN nodes(path) | n.account_id] AS cycle_accounts,
             size(rels) AS hop_count,
             round(reduce(total = 0.0, r IN rels | total + coalesce(r.total_amount, 0.0)), 2)
                 AS total_cycle_volume
        WHERE total_cycle_volume >= $min_volume
        RETURN origin.account_id AS origin_account,
               cycle_accounts,
               hop_count,
               total_cycle_volume
        ORDER BY total_cycle_volume DESC
        LIMIT 50
    """
    with driver.session() as session:
        result = session.run(cypher, min_volume=min_cycle_volume)
        return [dict(record) for record in result]


def persist_ring_alerts_to_postgres(rings: List[Dict[str, Any]], pg_dsn: str) -> int:
    """Persist detected circular ring alerts into PostgreSQL fact_aml_alerts."""
    if not rings:
        return 0

    sql = """
        INSERT INTO fact_aml_alerts (
            alert_id, account_id, rule_id, severity, risk_score,
            total_amount, tx_count, window_start, window_end, details, status
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, 'OPEN')
        ON CONFLICT (alert_id) DO UPDATE SET
            total_amount = EXCLUDED.total_amount,
            risk_score = EXCLUDED.risk_score,
            details = EXCLUDED.details,
            detected_at = NOW()
    """
    now = datetime.now(timezone.utc)
    inserted = 0

    with psycopg2.connect(pg_dsn) as conn:
        with conn.cursor() as cur:
            for ring in rings:
                cycle_key = "->".join(ring["cycle_accounts"])
                alert_id = hashlib.sha256(f"RING|{cycle_key}".encode("utf-8")).hexdigest()[:32]
                hop_count = int(ring["hop_count"])
                volume = float(ring["total_cycle_volume"])
                raw_score = 65.0 + hop_count * 6.0 + min(volume / 10000.0, 15.0)
                risk_score = min(100.0, round(raw_score, 2))
                severity = "CRITICAL" if risk_score >= 90.0 else "HIGH"
                details = json.dumps(
                    {
                        "rule": "CIRCULAR_RING",
                        "cycle_accounts": ring["cycle_accounts"],
                        "hop_count": hop_count,
                    }
                )
                cur.execute(
                    sql,
                    (
                        alert_id,
                        ring["origin_account"],
                        "CIRCULAR_RING",
                        severity,
                        risk_score,
                        volume,
                        hop_count,
                        now,
                        now,
                        details,
                    ),
                )
                inserted += 1
        conn.commit()
    return inserted


def run_graph_detection(
    jdbc_url: str,
    db_user: str,
    db_password: str,
    pg_dsn: str,
    neo4j_uri: str,
    neo4j_user: str,
    neo4j_password: str,
    lookback_hours: int = 24,
    jdbc_jar_path: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """Load recent transfers into Neo4j, detect multi-hop rings, and persist alerts."""
    spark = create_spark_session(
        app_name="AMLGraphRingDetector",
        jdbc_jar_path=jdbc_jar_path,
    )
    jdbc_props = {
        "user": db_user,
        "password": db_password,
        "driver": "org.postgresql.Driver",
    }

    try:
        tx_query = (
            f"(SELECT transaction_id, source_account_id, target_account_id, "
            f"amount, country_code, event_timestamp "
            f"FROM fact_transactions "
            f"WHERE event_timestamp >= NOW() - INTERVAL '{lookback_hours} hours') AS recent_tx"
        )
        tx_df = spark.read.jdbc(url=jdbc_url, table=tx_query, properties=jdbc_props)

        edges_df = build_transfer_edges_df(tx_df)
        features_df = extract_account_graph_features(tx_df)
        logger.info("Computed graph features for %d accounts", features_df.count())

        edge_records = [
            {
                "source_account_id": row["source_account_id"],
                "target_account_id": row["target_account_id"],
                "tx_count": int(row["tx_count"]),
                "total_amount": float(row["total_amount"]),
                "latest_timestamp": row["latest_timestamp"].isoformat()
                if row["latest_timestamp"]
                else datetime.now(timezone.utc).isoformat(),
                "sample_transaction_id": row["sample_transaction_id"],
                "country_code": row["country_code"] or "US",
            }
            for row in edges_df.collect()
        ]

        driver = GraphDatabase.driver(neo4j_uri, auth=(neo4j_user, neo4j_password))
        try:
            sync_edges_to_neo4j(driver, edge_records)
            rings = query_neo4j_cycles(driver)
        finally:
            driver.close()

        alert_count = persist_ring_alerts_to_postgres(rings, pg_dsn)
        logger.info("Detected %d circular rings; persisted %d alerts", len(rings), alert_count)
        return rings
    finally:
        spark.stop()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Sync transfer graph to Neo4j and detect multi-hop AML rings."
    )
    parser.add_argument("--lookback-hours", type=int, default=24)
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
    parser.add_argument("--neo4j-uri", default=os.getenv("NEO4J_URI", "bolt://neo4j:7687"))
    parser.add_argument("--neo4j-user", default=os.getenv("NEO4J_USER", "neo4j"))
    parser.add_argument(
        "--neo4j-password",
        default=os.getenv("NEO4J_PASSWORD", "aml_neo4j_password"),
    )
    parser.add_argument("--jdbc-jar", default=os.getenv("POSTGRES_JDBC_JAR", None))
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    run_graph_detection(
        jdbc_url=args.jdbc_url,
        db_user=args.db_user,
        db_password=args.db_password,
        pg_dsn=args.pg_dsn,
        neo4j_uri=args.neo4j_uri,
        neo4j_user=args.neo4j_user,
        neo4j_password=args.neo4j_password,
        lookback_hours=args.lookback_hours,
        jdbc_jar_path=args.jdbc_jar,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
