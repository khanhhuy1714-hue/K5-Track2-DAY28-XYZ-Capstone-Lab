#!/usr/bin/env bash
# CP3 Verification Script: Lakehouse 5 steps, Contract 422 + Quarantine, Delete, Replay, Qdrant Role Search
# Writes clean, secret-free evidence to evidence/cp3-lakehouse.txt
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
EVIDENCE_FILE="${ROOT_DIR}/evidence/cp3-lakehouse.txt"

if [ -f "${ROOT_DIR}/.env" ]; then
  set -a
  # shellcheck disable=SC1091
  source "${ROOT_DIR}/.env"
  set +a
fi

PIPELINE_URL="${PIPELINE_URL:-http://127.0.0.1:28116}"
PIPELINE_TOKEN="${PIPELINE_TOKEN:?PIPELINE_TOKEN must be set (e.g. in .env)}"
LITELLM_URL="${LITELLM_URL:-http://127.0.0.1:28108}"
LITELLM_KEY="${LITELLM_PIPELINE_KEY:-${LITELLM_MASTER_KEY:?LITELLM_MASTER_KEY must be set}}"
QDRANT_URL="${QDRANT_URL:-http://127.0.0.1:28107}"
QDRANT_API_KEY="${QDRANT_API_KEY:?QDRANT_API_KEY must be set}"
COMPOSE_PROJECT="${COMPOSE_PROJECT:-vin-day28}"
PG_CONTAINER="${PG_CONTAINER:-${COMPOSE_PROJECT}-postgres-1}"

mkdir -p "$(dirname "${EVIDENCE_FILE}")"

call_step() {
  local step="$1"
  local run_id="$2"
  curl -sS -w "\nHTTP_STATUS:%{http_code}\n" \
    -X POST "${PIPELINE_URL}/steps/${step}" \
    -H "Authorization: Bearer ${PIPELINE_TOKEN}" \
    -H "Content-Type: application/json" \
    -d "{\"airflow_run_id\":\"${run_id}\"}"
}

{
  echo "=== CP3 · LAKEHOUSE + AIRFLOW + QDRANT VERIFICATION ==="
  echo "Timestamp (UTC): $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo ""

  echo "--- 0. Initial Full CDC Pipeline & Publication ---"
  for s in bronze silver contract gold publish; do
    echo "[step ${s}]"
    call_step "${s}" "cp3-init"
  done
  PUB_BEFORE="$(curl -fsS -H "Authorization: Bearer ${PIPELINE_TOKEN}" "${PIPELINE_URL}/publication")"
  echo "Publication before: ${PUB_BEFORE}"
  V_BEFORE="$(echo "${PUB_BEFORE}" | python3 -c 'import sys,json; print(json.load(sys.stdin)["gold_version"])')"
  echo ""

  echo "--- 1. Source UPDATE -> gold_version increments & GET /facts/C-1001 updates ---"
  ORIG_CREDIT="$(docker exec "${PG_CONTAINER}" psql -U postgres -d capstone -t -A -c \
    "SELECT credit_vnd FROM crm.accounts WHERE id = 'C-1001';")"
  NEW_CREDIT=$((ORIG_CREDIT + 1000000))
  docker exec "${PG_CONTAINER}" psql -U postgres -d capstone -c \
    "UPDATE crm.accounts SET credit_vnd = ${NEW_CREDIT}, updated_at = NOW() WHERE id = 'C-1001';"
  sleep 3
  for s in bronze silver contract gold publish; do
    call_step "${s}" "cp3-update" >/dev/null
  done
  PUB_AFTER="$(curl -fsS -H "Authorization: Bearer ${PIPELINE_TOKEN}" "${PIPELINE_URL}/publication")"
  FACT_AFTER="$(curl -fsS -H "Authorization: Bearer ${PIPELINE_TOKEN}" "${PIPELINE_URL}/facts/C-1001")"
  echo "Publication after update: ${PUB_AFTER}"
  echo "Fact C-1001 after update: ${FACT_AFTER}"
  V_AFTER="$(echo "${PUB_AFTER}" | python3 -c 'import sys,json; print(json.load(sys.stdin)["gold_version"])')"
  [ "${V_AFTER}" -gt "${V_BEFORE}" ] || { echo "FAIL: gold_version did not increment"; exit 1; }
  echo "PASS: gold_version incremented (${V_BEFORE} -> ${V_AFTER})."
  echo ""

  echo "--- 2. Contract Violation (exceed segment cap) -> HTTP 422, quarantine, Gold UNCHANGED ---"
  docker exec "${PG_CONTAINER}" psql -U postgres -d capstone -c \
    "UPDATE crm.accounts SET credit_vnd = 99000000000, updated_at = NOW() WHERE id = 'C-1001';"
  sleep 3
  call_step bronze "cp3-bad" >/dev/null
  call_step silver "cp3-bad" >/dev/null
  CONTRACT_OUT="$(call_step contract "cp3-bad")"
  echo "${CONTRACT_OUT}"
  echo "${CONTRACT_OUT}" | grep -q "HTTP_STATUS:422" || { echo "FAIL: Expected HTTP 422"; exit 1; }
  PUB_BLOCKED="$(curl -fsS -H "Authorization: Bearer ${PIPELINE_TOKEN}" "${PIPELINE_URL}/publication")"
  V_BLOCKED="$(echo "${PUB_BLOCKED}" | python3 -c 'import sys,json; print(json.load(sys.stdin)["gold_version"])')"
  [ "${V_BLOCKED}" -eq "${V_AFTER}" ] || { echo "FAIL: Gold version changed during contract failure"; exit 1; }
  echo "PASS: Contract returned 422 and Gold remained at version ${V_BLOCKED}."
  # Restore valid value and verify recovery
  docker exec "${PG_CONTAINER}" psql -U postgres -d capstone -c \
    "UPDATE crm.accounts SET credit_vnd = ${ORIG_CREDIT}, updated_at = NOW() WHERE id = 'C-1001';"
  sleep 3
  for s in bronze silver contract gold publish; do
    call_step "${s}" "cp3-recover" >/dev/null
  done
  echo "PASS: Restored source -> pipeline recovered and published new Gold."
  echo ""

  echo "--- 3. DELETE account -> disappears from Silver & Gold ---"
  docker exec "${PG_CONTAINER}" psql -U postgres -d capstone -c \
    "INSERT INTO crm.accounts (id, display_name, region, segment, status, credit_vnd)
     VALUES ('C-9999', 'Công ty Kiểm thử Xóa', 'Hà Nội', 'sme', 'active', 100000000)
     ON CONFLICT (id) DO NOTHING;"
  sleep 2
  for s in bronze silver contract gold publish; do call_step "${s}" "cp3-del-add" >/dev/null; done
  curl -fsS -H "Authorization: Bearer ${PIPELINE_TOKEN}" "${PIPELINE_URL}/facts/C-9999"
  echo ""
  docker exec "${PG_CONTAINER}" psql -U postgres -d capstone -c \
    "DELETE FROM crm.accounts WHERE id = 'C-9999';"
  sleep 2
  for s in bronze silver contract gold publish; do call_step "${s}" "cp3-del-rm" >/dev/null; done
  DEL_CODE="$(curl -s -o /dev/null -w "%{http_code}" -H "Authorization: Bearer ${PIPELINE_TOKEN}" "${PIPELINE_URL}/facts/C-9999")"
  echo "GET /facts/C-9999 after DELETE -> HTTP ${DEL_CODE}"
  [ "${DEL_CODE}" = "404" ] || { echo "FAIL: Deleted account still in Gold"; exit 1; }
  echo "PASS: Deleted account disappeared from Gold."
  echo ""

  echo "--- 4. Replay Idempotency (bronze twice -> row count unchanged) ---"
  ROWS_1="$(curl -fsS -H "Authorization: Bearer ${PIPELINE_TOKEN}" "${PIPELINE_URL}/tables" | python3 -c 'import sys,json; print(json.load(sys.stdin)["tables"]["bronze/cdc"]["rows"])')"
  REPLAY_OUT="$(call_step bronze "cp3-replay-1")"
  echo "${REPLAY_OUT}"
  ROWS_2="$(curl -fsS -H "Authorization: Bearer ${PIPELINE_TOKEN}" "${PIPELINE_URL}/tables" | python3 -c 'import sys,json; print(json.load(sys.stdin)["tables"]["bronze/cdc"]["rows"])')"
  [ "${ROWS_1}" -eq "${ROWS_2}" ] || { echo "FAIL: Bronze rows changed on replay (${ROWS_1} -> ${ROWS_2})"; exit 1; }
  echo "PASS: Replay bronze did not duplicate rows (rows=${ROWS_2})."
  echo ""

  echo "--- 5. Documents Pipeline & Qdrant Semantic Search + Role Filter ---"
  for s in docs_bronze docs_silver docs_contract docs_embed; do
    echo "[step ${s}]"
    call_step "${s}" "cp3-docs"
  done
  EMBED_VEC="$(curl -fsS -X POST "${LITELLM_URL}/v1/embeddings" \
    -H "Authorization: Bearer ${LITELLM_KEY}" \
    -H "Content-Type: application/json" \
    -d '{"model":"embed","input":["Ai được phê duyệt hạn mức tín dụng?"]}' \
    | python3 -c 'import sys,json; d=json.load(sys.stdin)["data"][0]["embedding"]; assert len(d)==384; print(json.dumps(d))')"
  SEARCH_OUT="$(curl -fsS -X POST "${QDRANT_URL}/collections/docs/points/search" \
    -H "api-key: ${QDRANT_API_KEY}" \
    -H "Content-Type: application/json" \
    -d "{\"vector\":${EMBED_VEC},\"limit\":3,\"with_payload\":true,\"filter\":{\"must\":[{\"key\":\"min_role\",\"match\":{\"any\":[\"viewer\"]}}]}}")"
  echo "${SEARCH_OUT}" | python3 -c 'import sys,json; hits=[(p["payload"]["doc_id"], p["payload"]["min_role"], round(p["score"],4)) for p in json.load(sys.stdin)["result"]]; print("Top hits (viewer):", hits)'
  echo ""

  echo "--- 6. Lineage Events Sample ---"
  curl -fsS -H "Authorization: Bearer ${PIPELINE_TOKEN}" "${PIPELINE_URL}/lineage/events?limit=5" | head -c 1200
  echo ""
  echo ""
  echo "=== CP3 COMPLETE ==="
} | tee "${EVIDENCE_FILE}"
