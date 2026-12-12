#!/usr/bin/env bash
set -euo pipefail

export MSYS_NO_PATHCONV=1

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT_DIR}"

if command -v cygpath >/dev/null 2>&1; then
  HOST_ROOT_DIR="$(cygpath -m "${ROOT_DIR}")"
  HOST_HOME_DIR="$(cygpath -m "${HOME}")"
else
  HOST_ROOT_DIR="${ROOT_DIR}"
  HOST_HOME_DIR="${HOME}"
fi

resolve_python() {
  for candidate in python python3; do
    if command -v "${candidate}" >/dev/null 2>&1 && "${candidate}" -c "import sys" >/dev/null 2>&1; then
      echo "${candidate}"
      return 0
    fi
  done
  echo "Python 3.10+ executable not found in PATH." >&2
  return 1
}

if ! docker info >/dev/null 2>&1; then
  echo "Docker daemon is not running. Start Docker Desktop first." >&2
  exit 1
fi

PYTHON_BIN="$(resolve_python)"

echo "[1/6] Starting Docker infrastructure..."
docker compose up -d zookeeper kafka kafka-init postgres neo4j neo4j-init spark-master spark-worker

echo "[2/6] Waiting for Kafka, PostgreSQL, Neo4j, and Spark readiness..."
until docker exec aml-postgres pg_isready -U aml_user -d aml_warehouse >/dev/null 2>&1; do
  sleep 2
done
until docker exec aml-kafka kafka-topics --bootstrap-server localhost:9092 --list 2>/dev/null | grep -q "transactions.raw"; do
  sleep 2
done
until docker exec aml-neo4j cypher-shell -u neo4j -p aml_neo4j_password "RETURN 1;" >/dev/null 2>&1; do
  sleep 2
done
until docker exec aml-spark-master curl -sf http://localhost:8080 >/dev/null 2>&1; do
  sleep 2
done

echo "[3/6] Building Spark Java 17 shaded JAR..."
if command -v mvn >/dev/null 2>&1; then
  (cd "${ROOT_DIR}/spark-java-streaming" && mvn -B clean package -DskipTests)
else
  docker run --rm \
    -v "${HOST_ROOT_DIR}/spark-java-streaming:/workspace" \
    -v "${HOST_HOME_DIR}/.m2:/root/.m2" \
    -w /workspace \
    maven:3.9.9-eclipse-temurin-17 \
    mvn -B clean package -DskipTests
fi

SHADED_JAR="/opt/spark/apps/java-streaming/target/aml-streaming-job-1.0.0.jar"

echo "[4/6] Publishing simulated AML transaction stream to Kafka..."
"${PYTHON_BIN}" -m pip install --quiet -r "${HOST_ROOT_DIR}/producer/requirements.txt"
"${PYTHON_BIN}" "${HOST_ROOT_DIR}/producer/transaction_simulator.py" \
  --bootstrap-servers localhost:29092 \
  --rate 20 \
  --max-events 200 \
  --anomaly-ratio 0.25

echo "[5/6] Running Spark Java Structured Streaming (--once)..."
docker exec \
  -e KAFKA_STARTING_OFFSETS=earliest \
  aml-spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --class com.citi.aml.AmlStreamingJob \
  --conf spark.sql.adaptive.enabled=true \
  "${SHADED_JAR}" --once

echo "[6/6] Running PySpark batch reconciliation and Neo4j graph ring detection..."
docker exec aml-spark-master pip install --quiet neo4j==5.28.8 psycopg2-binary==2.9.13

TODAY_UTC="$(date -u +%Y-%m-%d)"
docker exec aml-spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --jars "${SHADED_JAR}" \
  /opt/spark/apps/pyspark-batch/batch_reconciliation_etl.py \
  --date "${TODAY_UTC}" \
  --jdbc-jar "${SHADED_JAR}"

docker exec aml-spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --jars "${SHADED_JAR}" \
  /opt/spark/apps/pyspark-batch/graph_ring_detector.py \
  --lookback-hours 24 \
  --jdbc-jar "${SHADED_JAR}"

echo "Pipeline summary from PostgreSQL:"
docker exec aml-postgres psql -U aml_user -d aml_warehouse -c \
  "SELECT rule_id, severity, COUNT(*) AS alert_count, ROUND(SUM(total_amount), 2) AS total_amount FROM fact_aml_alerts GROUP BY rule_id, severity ORDER BY alert_count DESC;"
docker exec aml-postgres psql -U aml_user -d aml_warehouse -c \
  "SELECT run_id, batch_date, streaming_tx_count, batch_tx_count, discrepancy_count, status FROM batch_reconciliation_log ORDER BY executed_at DESC LIMIT 5;"
