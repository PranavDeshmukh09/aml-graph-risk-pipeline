# aml-graph-risk-pipeline

End-to-end banking transaction monitoring pipeline for real-time Anti-Money Laundering (AML) alerting, nightly warehouse reconciliation, and multi-hop graph ring detection.

## Architecture

1. **Streaming ingestion (`producer/` + Kafka):** Publishes simulated banking transactions (`WIRE`, `ACH`, `CASH_DEPOSIT`, `INTERNAL_TRANSFER`, `SWIFT`) to the `transactions.raw` Kafka topic, including normal baseline traffic, structuring bursts below `$10,000`, velocity spikes, and circular layering chains.
2. **Real-time stream processing (`spark-java-streaming/`):** Java 17 Spark Structured Streaming job consumes `transactions.raw`, applies event-time watermarks and sliding windows, flags `STRUCTURING_SMURFING` and `VELOCITY_SPIKE` alerts, publishes alerts to `aml.alerts`, and executes idempotent JDBC upserts into PostgreSQL (`fact_transactions`, `raw_transactions_audit`, `fact_aml_alerts`).
3. **Batch reconciliation (`pyspark-batch-graph/batch_reconciliation_etl.py`):** PySpark nightly job joins daily transactions with `dim_account` using broadcast joins, archives `year/month/day` partitioned Parquet snapshots, and records streaming-vs-audit reconciliation counts in `batch_reconciliation_log`.
4. **Graph ring detection (`pyspark-batch-graph/graph_ring_detector.py`):** PySpark aggregates directed transfer edges and account centrality metrics, syncs `(Account)-[:TRANSFERRED_TO]->(Account)` relationships into Neo4j, queries 3-to-5-hop circular transfer rings, and writes `CIRCULAR_RING` alerts to `fact_aml_alerts`.

## Repository layout

```text
aml-graph-risk-pipeline/
├── .github/workflows/ci.yml
├── docker/
│   ├── neo4j/constraints.cypher
│   └── postgres/init_warehouse.sql
├── producer/
│   ├── config.py
│   ├── requirements.txt
│   └── transaction_simulator.py
├── spark-java-streaming/
│   ├── pom.xml
│   └── src/
│       ├── main/java/com/citi/aml/...
│       ├── main/resources/application.properties
│       └── test/java/com/citi/aml/VelocityStructuringRulesTest.java
├── pyspark-batch-graph/
│   ├── batch_reconciliation_etl.py
│   ├── graph_ring_detector.py
│   ├── requirements.txt
│   └── tests/test_reconciliation.py
├── scripts/run_pipeline.sh
└── docker-compose.yml
```

## Prerequisites

- Docker and Docker Compose v2+
- Python 3.10+ (for host-side Kafka simulator or local PyTest runs)
- Java 17 and Maven 3.9+ (optional if building inside Docker)

## Quick start

Start infrastructure services and apply PostgreSQL and Neo4j schemas:

```bash
docker compose up -d
```

Run the full automated pipeline (build Java JAR, simulate 200 transactions, run streaming `--once`, execute batch reconciliation, and run Neo4j cycle detection):

```bash
chmod +x scripts/run_pipeline.sh
./scripts/run_pipeline.sh
```

Run unit tests locally:

```bash
# Java 17 Spark unit tests
cd spark-java-streaming && mvn test

# Python linting and PySpark unit tests
flake8 --max-line-length=100 producer pyspark-batch-graph
pytest -v pyspark-batch-graph/tests
```

## Service endpoints

| Service | Host endpoint | Internal Docker endpoint | Credentials / Database |
| :--- | :--- | :--- | :--- |
| Kafka | `localhost:29092` | `kafka:9092` | Topics: `transactions.raw`, `aml.alerts`, `transactions.dlq` |
| PostgreSQL | `localhost:5432` | `postgres:5432` | DB: `aml_warehouse`, User: `aml_user`, Password: `aml_password` |
| Neo4j Browser | `http://localhost:7474` | `bolt://neo4j:7687` | User: `neo4j`, Password: `aml_neo4j_password` |
| Spark Master UI | `http://localhost:8080` | `spark://spark-master:7077` | Cluster UI |

## Spark performance configuration

- **Adaptive Query Execution:** `spark.sql.adaptive.enabled=true` and `spark.sql.adaptive.coalescePartitions.enabled=true`.
- **Broadcast Join Threshold:** `spark.sql.autoBroadcastJoinThreshold=10485760` (10 MB) plus explicit `broadcast()` on `dim_account`.
- **Partitioning and Caching:** Explicit `repartition("year", "month", "day")` before Parquet writes and `StorageLevel.MEMORY_AND_DISK` persistence during micro-batch sinks and reconciliation aggregations.
- **Stateful Streaming:** `2 minutes` event-time watermark with `5 minutes` sliding windows (`1 minute` slide) and `maxOffsetsPerTrigger=10000`.
