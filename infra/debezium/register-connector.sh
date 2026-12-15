#!/usr/bin/env bash
# Idempotent Debezium PostgreSQL connector registration script.
# Runs in the `register-cdc` one-shot container (quay.io/debezium/connect:3.2.0.Final).
set -euo pipefail

CONNECT_URL="${CONNECT_URL:-http://connect:8083}"
CONNECTOR_NAME="${CONNECTOR_NAME:-vin-capstone-postgres}"
CONFIG_TEMPLATE="${CONFIG_TEMPLATE:-/debezium/connector-capstone.json}"

PG_HOST="${PG_HOST:-postgres}"
PG_PORT="${PG_PORT:-5432}"
PG_DB="${PG_DB:-capstone}"
CDC_USER="${CDC_USER:-cdc}"
CDC_PASSWORD="${CDC_PASSWORD:?CDC_PASSWORD must be set}"

echo "[register-cdc] Waiting for Kafka Connect at ${CONNECT_URL}..."
for i in $(seq 1 60); do
  if curl -fsS "${CONNECT_URL}/connectors" >/dev/null 2>&1; then
    echo "[register-cdc] Kafka Connect is ready."
    break
  fi
  if [ "$i" -eq 60 ]; then
    echo "[register-cdc] ERROR: Kafka Connect not ready after 120s" >&2
    exit 1
  fi
  sleep 2
done

# Render config without printing secrets to stdout/logs
PAYLOAD_FILE="$(mktemp)"
trap 'rm -f "${PAYLOAD_FILE}"' EXIT

sed \
  -e "s|\${PG_HOST}|${PG_HOST}|g" \
  -e "s|\${PG_PORT}|${PG_PORT}|g" \
  -e "s|\${PG_DB}|${PG_DB}|g" \
  -e "s|\${CDC_USER}|${CDC_USER}|g" \
  -e "s|\${CDC_PASSWORD}|${CDC_PASSWORD}|g" \
  "${CONFIG_TEMPLATE}" > "${PAYLOAD_FILE}"

echo "[register-cdc] Upserting connector '${CONNECTOR_NAME}'..."
HTTP_CODE=$(curl -sS -o /tmp/register_resp.json -w "%{http_code}" \
  -X PUT \
  -H "Content-Type: application/json" \
  --data @"${PAYLOAD_FILE}" \
  "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/config")

if [ "${HTTP_CODE}" != "200" ] && [ "${HTTP_CODE}" != "201" ]; then
  echo "[register-cdc] ERROR: Connector PUT failed with HTTP ${HTTP_CODE}" >&2
  exit 1
fi

echo "[register-cdc] Waiting for connector '${CONNECTOR_NAME}' and task 0 to reach RUNNING..."
for i in $(seq 1 45); do
  STATUS_JSON="$(curl -fsS "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/status" || true)"
  if echo "${STATUS_JSON}" | grep -q '"connector":{"state":"RUNNING"' \
     && echo "${STATUS_JSON}" | grep -q '"tasks":\[{"id":0,"state":"RUNNING"'; then
    echo "[register-cdc] Connector '${CONNECTOR_NAME}' is RUNNING."
    exit 0
  fi
  sleep 2
done

echo "[register-cdc] ERROR: Connector did not reach RUNNING in time." >&2
curl -fsS "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/status" || true
exit 1
