# Project Workflow & Modular Breakdown: `aml-graph-risk-pipeline`

This document distributes the **Real-Time AML & Suspicious Activity Graph Pipeline** into independent, sequential, and testable modules.

---

## Module 1: Infrastructure, Orchestration & Storage Schemas
**Goal:** Establish the containerized backbone and consistent data contracts across all services.
- **Files:**
  - `docker-compose.yml` (Zookeeper, Kafka, PostgreSQL, Neo4j, Spark services)
  - `docker/postgres/init_warehouse.sql` (Star-schema OLAP warehouse: `dim_account`, `dim_customer`, `fact_transactions`, `fact_aml_alerts`, plus raw audit tables)
  - `docker/neo4j/constraints.cypher` (Uniqueness constraints & indexes on `Account` nodes and `TRANSFERRED_TO` relationships)
- **Deliverable:** One-command `docker-compose up -d` brings up healthy, networked services with initialized schemas.

## Module 2: Streaming Ingestion & Transaction Simulator
**Goal:** Simulate realistic banking transactions including normal traffic, structuring/smurfing, velocity spikes, and circular layering rings.
- **Files:**
  - `producer/requirements.txt`
  - `producer/config.py` (Kafka bootstrap servers, topic names, simulation rates)
  - `producer/transaction_simulator.py` (JSON event generator publishing to Kafka)
- **Deliverable:** Continuous, configurable stream of transaction events into Kafka.

## Module 3: Real-Time Stream Processing (Spark Java 17 + Maven)
**Goal:** Consume Kafka events in real time, apply watermarked stateful AML detection rules, and sink alerts/transactions.
- **Files:**
  - `spark-java-streaming/pom.xml`
  - `spark-java-streaming/src/main/resources/application.properties`
  - `spark-java-streaming/src/main/java/com/citi/aml/model/TransactionEvent.java`
  - `spark-java-streaming/src/main/java/com/citi/aml/model/AmlAlert.java`
  - `spark-java-streaming/src/main/java/com/citi/aml/rules/VelocityStructuringRules.java`
  - `spark-java-streaming/src/main/java/com/citi/aml/AmlStreamingJob.java`
  - `spark-java-streaming/src/test/java/com/citi/aml/VelocityStructuringRulesTest.java`
- **Deliverable:** Compiled, tested Spark Structured Streaming job with AQE, watermarking, and JDBC/Kafka sinks.

## Module 4: Batch Reconciliation & Graph Ring Detection (PySpark)
**Goal:** Perform nightly regulatory aggregation, Parquet data lake snapshots, and Neo4j multi-hop shell account ring detection.
- **Files:**
  - `pyspark-batch-graph/requirements.txt`
  - `pyspark-batch-graph/batch_reconciliation_etl.py` (Partitioned Parquet `year/month/day` + PostgreSQL reconciliation)
  - `pyspark-batch-graph/graph_ring_detector.py` (Neo4j `(Account)-[:TRANSFERRED_TO]->(Account)` cycle/layering detection)
  - `pyspark-batch-graph/tests/test_reconciliation.py`
- **Deliverable:** Tested PySpark batch & graph jobs with `MEMORY_AND_DISK` caching and broadcast join tuning.

## Module 5: Automation, CI/CD & Documentation
**Goal:** Tie the pipeline together with execution scripts, automated testing, and enterprise documentation.
- **Files:**
  - `scripts/run_pipeline.sh`
  - `.github/workflows/ci.yml` (Maven build + JUnit, PyTest + flake8, SQL schema validation)
  - `README.md`
- **Deliverable:** End-to-end runnable pipeline and green CI workflow.
