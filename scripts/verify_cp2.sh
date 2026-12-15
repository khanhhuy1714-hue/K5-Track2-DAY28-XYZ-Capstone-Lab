#!/usr/bin/env bash
# CP2 Verification Script: Deterministic Data + Postgres Seed + Debezium CDC + Kafka topics
# Writes clean, secret-free evidence to evidence/cp2-cdc.txt
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
EVIDENCE_FILE="${ROOT_DIR}/evidence/cp2-cdc.txt"
CONNECT_URL="${CONNECT_URL:-http://127.0.0.1:28115}"
CONNECTOR_NAME="${CONNECTOR_NAME:-vin-capstone-postgres}"
COMPOSE_PROJECT="${COMPOSE_PROJECT:-vin-day28}"
PG_CONTAINER="${PG_CONTAINER:-${COMPOSE_PROJECT}-postgres-1}"
KAFKA_CONTAINER="${KAFKA_CONTAINER:-${COMPOSE_PROJECT}-kafka-1}"

mkdir -p "$(dirname "${EVIDENCE_FILE}")"

{
  echo "=== CP2 · DỮ LIỆU VÀ CDC VERIFICATION ==="
  echo "Timestamp (UTC): $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo ""

  echo "--- 1. Deterministic Data Generation (2 runs -> identical SHA-256) ---"
  TMP1="$(mktemp -d)"
  TMP2="$(mktemp -d)"
  trap 'rm -rf "${TMP1}" "${TMP2}"' EXIT
  python3 "${ROOT_DIR}/scripts/generate_data.py" --seed 282026 --out-dir "${TMP1}" --print-checksums > "${TMP1}/out.json"
  python3 "${ROOT_DIR}/scripts/generate_data.py" --seed 282026 --out-dir "${TMP2}" --print-checksums > "${TMP2}/out.json"
  diff -u "${TMP1}/out.json" "${TMP2}/out.json"
  cat "${TMP1}/out.json"
  echo "PASS: Two runs with seed=282026 produced identical SHA-256 checksums."
  echo ""

  echo "--- 2. Postgres Source Counts & Publication ---"
  docker exec "${PG_CONTAINER}" psql -U postgres -d capstone -c "
    SELECT 'crm.accounts' AS table_name, COUNT(*) AS rows FROM crm.accounts
    UNION ALL SELECT 'erp.orders', COUNT(*) FROM erp.orders
    UNION ALL SELECT 'erp.credit_requests', COUNT(*) FROM erp.credit_requests;
  "
  docker exec "${PG_CONTAINER}" psql -U postgres -d capstone -c "
    SELECT pubname, schemaname, tablename
    FROM pg_publication_tables
    WHERE pubname = 'day28_publication'
    ORDER BY schemaname, tablename;
  "
  echo ""

  echo "--- 3. Debezium Connector Status ---"
  STATUS_JSON="$(curl -fsS "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/status")"
  echo "${STATUS_JSON}"
  echo "${STATUS_JSON}" | grep -q '"state":"RUNNING"' || { echo "FAIL: Connector not RUNNING"; exit 1; }
  echo "PASS: Debezium connector is RUNNING."
  echo ""

  echo "--- 4. Kafka Topics (vin.*) ---"
  docker exec "${KAFKA_CONTAINER}" /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --list | grep '^vin\.' | sort
  echo ""

  echo "--- 5. Live CDC Mutation Test (UPDATE credit_vnd -> Kafka event) ---"
  ORIG_CREDIT="$(docker exec "${PG_CONTAINER}" psql -U postgres -d capstone -t -A -c \
    "SELECT credit_vnd FROM crm.accounts WHERE id = 'C-1001';")"
  NEW_CREDIT=$((ORIG_CREDIT + 1000000))
  docker exec "${PG_CONTAINER}" psql -U postgres -d capstone -c \
    "UPDATE crm.accounts SET credit_vnd = ${NEW_CREDIT}, updated_at = NOW() WHERE id = 'C-1001';"
  sleep 3
  docker exec "${KAFKA_CONTAINER}" /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server localhost:9092 \
    --topic vin.crm.accounts \
    --from-beginning --timeout-ms 5000 2>/dev/null | grep -F "\"credit_vnd\":${NEW_CREDIT}" | tail -n 1
  # Restore original credit_vnd cleanly
  docker exec "${PG_CONTAINER}" psql -U postgres -d capstone -c \
    "UPDATE crm.accounts SET credit_vnd = ${ORIG_CREDIT}, updated_at = NOW() WHERE id = 'C-1001';"
  echo "PASS: Live CDC UPDATE event observed on vin.crm.accounts and restored."
  echo ""
  echo "=== CP2 COMPLETE ==="
} | tee "${EVIDENCE_FILE}"
