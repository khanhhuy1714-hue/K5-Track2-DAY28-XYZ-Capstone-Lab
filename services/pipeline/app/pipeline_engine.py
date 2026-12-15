"""Core 9-step lakehouse & document indexing pipeline engine.

Steps:
  CDC Lakehouse:  bronze -> silver -> contract -> gold -> publish
  Documents RAG:  docs_bronze -> docs_silver -> docs_contract -> docs_embed
"""

from __future__ import annotations

import hashlib
import json
import re
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Callable

import duckdb
import httpx
import pyarrow as pa
import yaml

from app.config import Settings
from app.kafka_reader import DebeziumKafkaReader, KafkaBatchReader, RawKafkaMessage
from app.lineage import LineageEmitter
from app.metrics import (
    PIPELINE_CDC_DELAY_SECONDS,
    PIPELINE_CONTRACT_FAILURES_TOTAL,
    PIPELINE_GOLD_VERSION,
    PIPELINE_PUBLISHED_SECONDS,
)
from app.storage import LakeStorage

TOPIC_TABLE_MAP = {
    "vin.crm.accounts": ("accounts", re.compile(r"^C-[0-9]+$")),
    "vin.erp.orders": ("orders", re.compile(r"^O-[0-9]+$")),
    "vin.erp.credit_requests": ("credit_requests", re.compile(r"^R-[0-9]+$")),
}

BRONZE_CDC_SCHEMA = pa.schema(
    [
        ("topic", pa.string()),
        ("offset_id", pa.int64()),
        ("key_id", pa.string()),
        ("op", pa.string()),
        ("after_json", pa.string()),
        ("source_ms", pa.int64()),
        ("ingested_at", pa.string()),
    ]
)

SILVER_ACCOUNTS_SCHEMA = pa.schema(
    [
        ("id", pa.string()),
        ("display_name", pa.string()),
        ("region", pa.string()),
        ("segment", pa.string()),
        ("status", pa.string()),
        ("credit_vnd", pa.int64()),
        ("updated_at", pa.string()),
    ]
)

SILVER_ORDERS_SCHEMA = pa.schema(
    [
        ("id", pa.string()),
        ("account_id", pa.string()),
        ("amount_vnd", pa.int64()),
        ("status", pa.string()),
        ("updated_at", pa.string()),
    ]
)

SILVER_CREDIT_REQUESTS_SCHEMA = pa.schema(
    [
        ("id", pa.string()),
        ("account_id", pa.string()),
        ("requested_vnd", pa.int64()),
        ("reason", pa.string()),
        ("status", pa.string()),
        ("idempotency_key", pa.string()),
        ("updated_at", pa.string()),
    ]
)

BRONZE_DOCS_SCHEMA = pa.schema(
    [
        ("doc_id", pa.string()),
        ("revision", pa.string()),
        ("op", pa.string()),
        ("payload_json", pa.string()),
        ("ingested_at", pa.string()),
    ]
)

SILVER_DOCS_SCHEMA = pa.schema(
    [
        ("id", pa.string()),
        ("title", pa.string()),
        ("category", pa.string()),
        ("min_role", pa.string()),
        ("content", pa.string()),
        ("revision", pa.string()),
    ]
)


class ContractViolationError(Exception):
    """Raised when an ODCS data contract fails (mapped to HTTP 422, no Airflow retry)."""

    def __init__(self, message: str, failed: list[dict[str, Any]], report_path: str, quarantine_path: str) -> None:
        super().__init__(message)
        self.message = message
        self.failed = failed
        self.report_path = report_path
        self.quarantine_path = quarantine_path


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _ts_slug() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S_%fZ")


def _extract_key_id(msg: RawKafkaMessage) -> str | None:
    if isinstance(msg.key, dict):
        val = msg.key.get("id")
        return str(val) if val is not None else None
    if isinstance(msg.key, str) and msg.key.strip():
        return msg.key.strip()
    if isinstance(msg.value, dict):
        after = msg.value.get("after")
        before = msg.value.get("before")
        if isinstance(after, dict) and after.get("id") is not None:
            return str(after["id"])
        if isinstance(before, dict) and before.get("id") is not None:
            return str(before["id"])
    return None


def _normalize_timestamp(val: Any) -> str:
    if val is None:
        return ""
    if isinstance(val, (int, float)):
        # Debezium may encode timestamps as epoch microseconds or milliseconds
        sec = val / 1_000_000.0 if val > 10**14 else (val / 1_000.0 if val > 10**11 else float(val))
        return datetime.fromtimestamp(sec, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return str(val)


def _to_int_or_none(val: Any) -> int | None:
    if val is None:
        return None
    try:
        return int(val)
    except (TypeError, ValueError):
        return None


def deterministic_doc_point_id(doc_id: str) -> str:
    """Deterministic UUID5 point ID for Qdrant from doc_id."""
    return str(uuid.uuid5(uuid.NAMESPACE_DNS, f"vin-day28:doc:{doc_id}"))


class PipelineEngine:
    def __init__(
        self,
        settings: Settings,
        storage: LakeStorage | None = None,
        kafka_reader: KafkaBatchReader | None = None,
        pg_publisher: Callable[[list[dict[str, Any]], int, str], None] | None = None,
        embedder: Callable[[list[str]], list[list[float]]] | None = None,
        qdrant_syncer: Callable[[list[dict[str, Any]], list[list[float]]], dict[str, int]] | None = None,
    ) -> None:
        self.settings = settings
        self.storage = storage or LakeStorage(settings)
        self.lineage = LineageEmitter(self.storage)
        self.kafka_reader = kafka_reader or DebeziumKafkaReader(settings.kafka_bootstrap_servers)
        self._pg_publisher = pg_publisher or self._default_pg_publish
        self._embedder = embedder or self._default_embed_texts
        self._qdrant_syncer = qdrant_syncer or self._default_qdrant_sync

    # ------------------------------------------------------------------
    # STEP 1: CDC -> Bronze
    # ------------------------------------------------------------------
    def _last_bronze_offsets(self) -> dict[str, int]:
        if not self.storage.table_exists("bronze/cdc"):
            return {}
        tbl = self.storage.read_delta("bronze/cdc")
        if tbl.num_rows == 0:
            return {}
        con = duckdb.connect()
        try:
            con.register("bronze_cdc", tbl)
            rows = con.execute("SELECT topic, MAX(offset_id) FROM bronze_cdc GROUP BY topic").fetchall()
            return {str(topic): int(max_off) for topic, max_off in rows}
        finally:
            con.close()

    def step_bronze(self, run_id: str) -> dict[str, Any]:
        self.lineage.emit(
            step="bronze",
            event_type="START",
            run_id=run_id,
            inputs=[f"kafka/{t}" for t in self.settings.kafka_topics],
        )
        try:
            last_offsets = self._last_bronze_offsets()
            batch = self.kafka_reader.read_since(
                topics=self.settings.kafka_topics,
                last_offsets=last_offsets,
                max_rows=self.settings.kafka_max_batch_rows,
                timeout_ms=self.settings.kafka_poll_timeout_ms,
            )

            valid_rows: list[dict[str, Any]] = []
            quarantined: list[dict[str, Any]] = []
            now_iso = _utc_now_iso()

            for msg in batch:
                topic_meta = TOPIC_TABLE_MAP.get(msg.topic)
                if topic_meta is None:
                    quarantined.append({"reason": "unknown_topic", "topic": msg.topic, "offset": msg.offset})
                    continue
                _, id_pattern = topic_meta
                key_id = _extract_key_id(msg)

                # Handle Kafka tombstone (value is None after a DELETE)
                if msg.value is None:
                    if key_id and id_pattern.match(key_id):
                        valid_rows.append(
                            {
                                "topic": msg.topic,
                                "offset_id": int(msg.offset),
                                "key_id": key_id,
                                "op": "tombstone",
                                "after_json": None,
                                "source_ms": int(msg.timestamp_ms or 0),
                                "ingested_at": now_iso,
                            }
                        )
                    else:
                        quarantined.append(
                            {
                                "reason": "invalid_tombstone_key",
                                "topic": msg.topic,
                                "offset": msg.offset,
                                "key": msg.key,
                            }
                        )
                    continue

                if not isinstance(msg.value, dict) or "__malformed_raw__" in msg.value:
                    quarantined.append(
                        {"reason": "malformed_json_value", "topic": msg.topic, "offset": msg.offset, "value": msg.value}
                    )
                    continue

                op = msg.value.get("op")
                after = msg.value.get("after")
                source = msg.value.get("source") if isinstance(msg.value.get("source"), dict) else {}
                source_ms = int(source.get("ts_ms") or msg.value.get("ts_ms") or msg.timestamp_ms or 0)

                if not key_id or not id_pattern.match(key_id):
                    quarantined.append(
                        {"reason": "invalid_key_id", "topic": msg.topic, "offset": msg.offset, "key_id": key_id}
                    )
                    continue

                if op not in ("c", "r", "u", "d"):
                    quarantined.append(
                        {"reason": "invalid_op", "topic": msg.topic, "offset": msg.offset, "key_id": key_id, "op": op}
                    )
                    continue

                if op in ("c", "r", "u") and not isinstance(after, dict):
                    quarantined.append(
                        {
                            "reason": "missing_after_payload",
                            "topic": msg.topic,
                            "offset": msg.offset,
                            "key_id": key_id,
                            "op": op,
                        }
                    )
                    continue

                valid_rows.append(
                    {
                        "topic": msg.topic,
                        "offset_id": int(msg.offset),
                        "key_id": key_id,
                        "op": str(op),
                        "after_json": json.dumps(after, ensure_ascii=False, sort_keys=True) if after is not None else None,
                        "source_ms": source_ms,
                        "ingested_at": now_iso,
                    }
                )

            quarantine_path = None
            if quarantined:
                PIPELINE_CONTRACT_FAILURES_TOTAL.labels(dataset="bronze_cdc", check="envelope").inc(len(quarantined))
                quarantine_path = self.storage.put_json(
                    f"quarantine/bronze/{_ts_slug()}_{run_id}.json",
                    {"run_id": run_id, "count": len(quarantined), "records": quarantined},
                )

            if not valid_rows:
                current_bronze_ver = self.storage.open_delta("bronze/cdc").version() if self.storage.table_exists("bronze/cdc") else None
                pub = self.get_publication()
                published_bronze_ver = pub.get("bronze_version") if pub else None
                pending_publish = current_bronze_ver is not None and current_bronze_ver != published_bronze_ver
                self.lineage.emit(
                    step="bronze",
                    event_type="COMPLETE",
                    run_id=run_id,
                    inputs=[f"kafka/{t}" for t in self.settings.kafka_topics],
                    outputs=[{"name": "bronze/cdc", "rowCount": 0}],
                )
                return {
                    "changed": False,
                    "pending_publish": pending_publish,
                    "should_continue": pending_publish,
                    "rows": 0,
                    "bronze_version": current_bronze_ver,
                    "quarantined": len(quarantined),
                    "quarantine_path": quarantine_path,
                }

            arrow_tbl = pa.Table.from_pylist(valid_rows, schema=BRONZE_CDC_SCHEMA)
            version = self.storage.write_delta("bronze/cdc", arrow_tbl, mode="append")
            self.lineage.emit(
                step="bronze",
                event_type="COMPLETE",
                run_id=run_id,
                inputs=[f"kafka/{t}" for t in self.settings.kafka_topics],
                outputs=[{"name": "bronze/cdc", "rowCount": len(valid_rows), "version": version}],
            )
            return {
                "changed": True,
                "pending_publish": True,
                "should_continue": True,
                "rows": len(valid_rows),
                "version": version,
                "bronze_version": version,
                "quarantined": len(quarantined),
                "quarantine_path": quarantine_path,
            }
        except Exception as exc:
            self.lineage.emit(step="bronze", event_type="FAIL", run_id=run_id, extra_facets={"error": str(exc)})
            raise

    # ------------------------------------------------------------------
    # STEP 2: Bronze -> Silver
    # ------------------------------------------------------------------
    def step_silver(self, run_id: str) -> dict[str, Any]:
        self.lineage.emit(step="silver", event_type="START", run_id=run_id, inputs=["bronze/cdc"])
        try:
            if not self.storage.table_exists("bronze/cdc"):
                raise RuntimeError("bronze/cdc table does not exist yet")

            bronze_dt = self.storage.open_delta("bronze/cdc")
            bronze_version = int(bronze_dt.version())
            bronze_tbl = bronze_dt.to_pyarrow_table()
            con = duckdb.connect()
            counts: dict[str, int] = {}
            versions: dict[str, int] = {}
            outputs: list[dict[str, Any]] = []

            try:
                con.register("bronze_cdc", bronze_tbl)
                for topic, (table_name, _) in TOPIC_TABLE_MAP.items():
                    latest_rows = con.execute(
                        """
                        WITH ranked AS (
                            SELECT
                                key_id,
                                op,
                                after_json,
                                ROW_NUMBER() OVER (PARTITION BY key_id ORDER BY offset_id DESC) AS rn
                            FROM bronze_cdc
                            WHERE topic = ? AND op != 'tombstone'
                        )
                        SELECT key_id, after_json
                        FROM ranked
                        WHERE rn = 1 AND op != 'd' AND after_json IS NOT NULL
                        ORDER BY key_id
                        """,
                        [topic],
                    ).fetchall()

                    parsed: list[dict[str, Any]] = []
                    for key_id, after_json in latest_rows:
                        payload = json.loads(after_json)
                        if table_name == "accounts":
                            parsed.append(
                                {
                                    "id": str(payload.get("id", key_id)),
                                    "display_name": str(payload.get("display_name") or ""),
                                    "region": str(payload.get("region") or ""),
                                    "segment": str(payload.get("segment") or ""),
                                    "status": str(payload.get("status") or ""),
                                    "credit_vnd": _to_int_or_none(payload.get("credit_vnd")),
                                    "updated_at": _normalize_timestamp(payload.get("updated_at")),
                                }
                            )
                        elif table_name == "orders":
                            parsed.append(
                                {
                                    "id": str(payload.get("id", key_id)),
                                    "account_id": str(payload.get("account_id") or ""),
                                    "amount_vnd": _to_int_or_none(payload.get("amount_vnd")),
                                    "status": str(payload.get("status") or ""),
                                    "updated_at": _normalize_timestamp(payload.get("updated_at")),
                                }
                            )
                        elif table_name == "credit_requests":
                            parsed.append(
                                {
                                    "id": str(payload.get("id", key_id)),
                                    "account_id": str(payload.get("account_id") or ""),
                                    "requested_vnd": _to_int_or_none(payload.get("requested_vnd")),
                                    "reason": str(payload.get("reason") or ""),
                                    "status": str(payload.get("status") or ""),
                                    "idempotency_key": str(payload.get("idempotency_key") or ""),
                                    "updated_at": _normalize_timestamp(payload.get("updated_at")),
                                }
                            )

                    schema = {
                        "accounts": SILVER_ACCOUNTS_SCHEMA,
                        "orders": SILVER_ORDERS_SCHEMA,
                        "credit_requests": SILVER_CREDIT_REQUESTS_SCHEMA,
                    }[table_name]
                    arrow_tbl = pa.Table.from_pylist(parsed, schema=schema)
                    rel_path = f"silver/{table_name}"
                    ver = self.storage.write_delta(rel_path, arrow_tbl, mode="overwrite")
                    counts[table_name] = len(parsed)
                    versions[table_name] = ver
                    outputs.append({"name": rel_path, "rowCount": len(parsed), "version": ver})
            finally:
                con.close()

            self.storage.put_json(
                "silver/build_receipt.json",
                {
                    "bronze_version": bronze_version,
                    "silver_versions": versions,
                    "run_id": run_id,
                    "built_at": _utc_now_iso(),
                },
            )

            self.lineage.emit(
                step="silver",
                event_type="COMPLETE",
                run_id=run_id,
                inputs=["bronze/cdc"],
                outputs=outputs,
            )
            return {
                "changed": True,
                "bronze_version": bronze_version,
                "counts": counts,
                "versions": versions,
            }
        except Exception as exc:
            self.lineage.emit(step="silver", event_type="FAIL", run_id=run_id, extra_facets={"error": str(exc)})
            raise

    # ------------------------------------------------------------------
    # STEP 3: ODCS Data Contract on Silver
    # ------------------------------------------------------------------
    def _run_contract(
        self,
        *,
        step_name: str,
        run_id: str,
        contract_path: Any,
        tables: dict[str, str],
    ) -> dict[str, Any]:
        self.lineage.emit(step=step_name, event_type="START", run_id=run_id, inputs=list(tables.values()))
        spec = yaml.safe_load(contract_path.read_text(encoding="utf-8"))
        checks: list[dict[str, Any]] = spec.get("checks", [])

        con = duckdb.connect()
        results: list[dict[str, Any]] = []
        failed: list[dict[str, Any]] = []
        quarantine_samples: list[dict[str, Any]] = []

        try:
            for view_name, rel_path in tables.items():
                if not self.storage.table_exists(rel_path):
                    raise RuntimeError(f"Required Silver table missing: {rel_path}")
                con.register(view_name, self.storage.read_delta(rel_path))

            for chk in checks:
                chk_id = chk["id"]
                dataset = chk["dataset"]
                sql = chk["sql"]
                violations = int(con.execute(sql).fetchone()[0])
                entry = {
                    "id": chk_id,
                    "dataset": dataset,
                    "name": chk.get("name", chk_id),
                    "severity": chk.get("severity", "error"),
                    "violations": violations,
                    "passed": violations == 0,
                }
                results.append(entry)
                if violations > 0:
                    PIPELINE_CONTRACT_FAILURES_TOTAL.labels(dataset=dataset, check=chk_id).inc(violations)
                    samples: list[dict[str, Any]] = []
                    if chk.get("sample_sql"):
                        cur = con.execute(chk["sample_sql"])
                        cols = [d[0] for d in cur.description]
                        samples = [dict(zip(cols, row)) for row in cur.fetchall()]
                    entry_with_samples = {**entry, "samples": samples}
                    failed.append(entry_with_samples)
                    quarantine_samples.append(entry_with_samples)
        finally:
            con.close()

        report_payload = {
            "contract_id": spec.get("id"),
            "contract_version": spec.get("version"),
            "run_id": run_id,
            "checked_at": _utc_now_iso(),
            "ok": len(failed) == 0,
            "total_checks": len(checks),
            "failed_checks": len(failed),
            "results": results,
        }
        report_path = self.storage.put_json(f"contracts/{step_name}_{_ts_slug()}_{run_id}.json", report_payload)

        if failed:
            quarantine_path = self.storage.put_json(
                f"quarantine/{step_name}/{_ts_slug()}_{run_id}.json",
                {
                    "run_id": run_id,
                    "contract_id": spec.get("id"),
                    "failed_at": _utc_now_iso(),
                    "failed": quarantine_samples,
                },
            )
            self.lineage.emit(
                step=step_name,
                event_type="FAIL",
                run_id=run_id,
                inputs=list(tables.values()),
                extra_facets={
                    "contractFailure": {
                        "failedCount": len(failed),
                        "failedChecks": [f["id"] for f in failed],
                        "quarantinePath": quarantine_path,
                    }
                },
            )
            raise ContractViolationError(
                message=f"Data contract '{spec.get('id')}' failed ({len(failed)} check(s) violated)",
                failed=failed,
                report_path=report_path,
                quarantine_path=quarantine_path,
            )

        self.lineage.emit(
            step=step_name,
            event_type="COMPLETE",
            run_id=run_id,
            inputs=list(tables.values()),
            outputs=[{"name": f"contracts/{step_name}", "rowCount": len(checks)}],
        )
        return {
            "ok": True,
            "changed": True,
            "checks": len(checks),
            "report_path": report_path,
        }

    def _current_silver_versions(self) -> dict[str, int]:
        versions: dict[str, int] = {}
        for name in ("accounts", "orders", "credit_requests"):
            rel = f"silver/{name}"
            if not self.storage.table_exists(rel):
                raise RuntimeError(f"Required Silver table missing: {rel}")
            versions[name] = int(self.storage.open_delta(rel).version())
        return versions

    def _require_approved_silver(self, step_name: str, run_id: str) -> tuple[dict[str, int], int]:
        current_versions = self._current_silver_versions()
        approval = self.storage.get_json("contracts/silver_approved.json")
        if (
            not approval
            or not approval.get("approved")
            or approval.get("silver_versions") != current_versions
            or approval.get("bronze_version") is None
        ):
            PIPELINE_CONTRACT_FAILURES_TOTAL.labels(dataset="silver", check=f"{step_name}_contract_gate").inc()
            detail = [
                {
                    "id": f"{step_name}_requires_approved_silver",
                    "dataset": "silver",
                    "name": "Silver tables must pass ODCS data contract before Gold/Publish",
                    "severity": "error",
                    "violations": 1,
                    "passed": False,
                    "current_silver_versions": current_versions,
                    "approved_silver_versions": approval.get("silver_versions") if approval else None,
                }
            ]
            raise ContractViolationError(
                message=(
                    f"Blocked '{step_name}': current Silver versions {current_versions} "
                    f"have not passed data contract"
                ),
                failed=detail,
                report_path="",
                quarantine_path="",
            )
        return current_versions, int(approval["bronze_version"])

    def step_contract(self, run_id: str) -> dict[str, Any]:
        silver_versions = self._current_silver_versions()
        silver_receipt = self.storage.get_json("silver/build_receipt.json")
        if (
            not silver_receipt
            or silver_receipt.get("silver_versions") != silver_versions
            or silver_receipt.get("bronze_version") is None
        ):
            raise RuntimeError(
                f"Missing or stale silver/build_receipt.json for Silver versions {silver_versions}; run step 'silver' first"
            )
        bronze_version = int(silver_receipt["bronze_version"])
        result = self._run_contract(
            step_name="contract",
            run_id=run_id,
            contract_path=self.settings.silver_contract_path,
            tables={
                "silver_accounts": "silver/accounts",
                "silver_orders": "silver/orders",
                "silver_credit_requests": "silver/credit_requests",
            },
        )
        self.storage.put_json(
            "contracts/silver_approved.json",
            {
                "approved": True,
                "silver_versions": silver_versions,
                "bronze_version": bronze_version,
                "run_id": run_id,
                "approved_at": _utc_now_iso(),
                "report_path": result["report_path"],
            },
        )
        result["silver_versions"] = silver_versions
        result["bronze_version"] = bronze_version
        return result

    # ------------------------------------------------------------------
    # STEP 4: Silver -> Gold (DuckDB + Delta)
    # ------------------------------------------------------------------
    def step_gold(self, run_id: str) -> dict[str, Any]:
        inputs = ["silver/accounts", "silver/orders", "silver/credit_requests"]
        self.lineage.emit(step="gold", event_type="START", run_id=run_id, inputs=inputs)
        try:
            approved_silver, bronze_ver = self._require_approved_silver("gold", run_id)

            con = duckdb.connect()
            try:
                con.register("silver_accounts", self.storage.read_delta("silver/accounts", version=approved_silver["accounts"]))
                con.register("silver_orders", self.storage.read_delta("silver/orders", version=approved_silver["orders"]))
                con.register(
                    "silver_credit_requests",
                    self.storage.read_delta("silver/credit_requests", version=approved_silver["credit_requests"]),
                )

                # Confirmed revenue definition: orders with status IN ('confirmed', 'paid')
                account_facts_tbl = con.execute(
                    """
                    WITH order_agg AS (
                        SELECT
                            account_id,
                            CAST(COUNT(*) FILTER (WHERE status IN ('confirmed', 'paid')) AS BIGINT) AS confirmed_order_count,
                            CAST(COALESCE(SUM(amount_vnd) FILTER (WHERE status IN ('confirmed', 'paid')), 0) AS BIGINT) AS confirmed_total_vnd
                        FROM silver_orders
                        GROUP BY account_id
                    ),
                    req_agg AS (
                        SELECT
                            account_id,
                            CAST(COUNT(*) FILTER (WHERE status = 'submitted') AS BIGINT) AS open_credit_requests
                        FROM silver_credit_requests
                        GROUP BY account_id
                    )
                    SELECT
                        a.id AS account_id,
                        a.display_name,
                        a.region,
                        a.segment,
                        a.status,
                        CAST(a.credit_vnd AS BIGINT) AS credit_vnd,
                        CAST(COALESCE(o.confirmed_order_count, 0) AS BIGINT) AS confirmed_order_count,
                        CAST(COALESCE(o.confirmed_total_vnd, 0) AS BIGINT) AS confirmed_total_vnd,
                        CAST(COALESCE(r.open_credit_requests, 0) AS BIGINT) AS open_credit_requests,
                        a.updated_at
                    FROM silver_accounts a
                    LEFT JOIN order_agg o ON a.id = o.account_id
                    LEFT JOIN req_agg r ON a.id = r.account_id
                    ORDER BY a.id
                    """
                ).to_arrow_table()

                con.register("gold_account_facts_tmp", account_facts_tbl)
                region_summary_tbl = con.execute(
                    """
                    SELECT
                        region,
                        CAST(COUNT(*) AS BIGINT) AS accounts_count,
                        CAST(COUNT(*) FILTER (WHERE status = 'active') AS BIGINT) AS active_accounts_count,
                        CAST(COALESCE(SUM(credit_vnd), 0) AS BIGINT) AS total_credit_vnd,
                        CAST(COALESCE(SUM(confirmed_order_count), 0) AS BIGINT) AS confirmed_order_count,
                        CAST(COALESCE(SUM(confirmed_total_vnd), 0) AS BIGINT) AS confirmed_total_vnd,
                        CAST(COALESCE(SUM(open_credit_requests), 0) AS BIGINT) AS open_credit_requests
                    FROM gold_account_facts_tmp
                    GROUP BY region
                    ORDER BY region
                    """
                ).to_arrow_table()
            finally:
                con.close()

            facts_ver = self.storage.write_delta("gold/account_facts", account_facts_tbl, mode="overwrite")
            region_ver = self.storage.write_delta("gold/region_summary", region_summary_tbl, mode="overwrite")
            self.storage.put_json(
                "gold/build_receipt.json",
                {
                    "gold_version": int(facts_ver),
                    "region_summary_version": int(region_ver),
                    "silver_versions": approved_silver,
                    "bronze_version": bronze_ver,
                    "run_id": run_id,
                    "built_at": _utc_now_iso(),
                },
            )

            self.lineage.emit(
                step="gold",
                event_type="COMPLETE",
                run_id=run_id,
                inputs=inputs,
                outputs=[
                    {"name": "gold/account_facts", "rowCount": account_facts_tbl.num_rows, "version": facts_ver},
                    {"name": "gold/region_summary", "rowCount": region_summary_tbl.num_rows, "version": region_ver},
                ],
            )
            return {
                "changed": True,
                "gold_version": facts_ver,
                "region_summary_version": region_ver,
                "silver_versions": approved_silver,
                "account_facts_rows": account_facts_tbl.num_rows,
                "region_summary_rows": region_summary_tbl.num_rows,
            }
        except Exception as exc:
            self.lineage.emit(step="gold", event_type="FAIL", run_id=run_id, extra_facets={"error": str(exc)})
            raise

    # ------------------------------------------------------------------
    # STEP 5: Publish Gold -> Postgres serving + manifests/latest.json
    # ------------------------------------------------------------------
    def _default_pg_publish(self, rows: list[dict[str, Any]], gold_version: int, published_at: str) -> None:
        import psycopg  # type: ignore

        if self.settings.pg_dsn:
            conn = psycopg.connect(self.settings.pg_dsn)
        else:
            conn = psycopg.connect(
                host=self.settings.pg_host,
                port=self.settings.pg_port,
                dbname=self.settings.pg_database,
                user=self.settings.pg_user,
                password=self.settings.pg_password,
            )

        with conn:
            with conn.cursor() as cur:
                account_ids = [r["account_id"] for r in rows]
                if account_ids:
                    cur.execute(
                        "DELETE FROM serving.account_features WHERE NOT (account_id = ANY(%s))",
                        (account_ids,),
                    )
                else:
                    cur.execute("DELETE FROM serving.account_features")

                payload = [
                    {
                        "account_id": r["account_id"],
                        "display_name": r["display_name"],
                        "region": r["region"],
                        "segment": r["segment"],
                        "credit_vnd": int(r["credit_vnd"]),
                        "confirmed_order_count": int(r["confirmed_order_count"]),
                        "confirmed_total_vnd": int(r["confirmed_total_vnd"]),
                        "open_credit_requests": int(r["open_credit_requests"]),
                        "gold_version": int(gold_version),
                    }
                    for r in rows
                ]
                cur.executemany(
                    """
                    INSERT INTO serving.account_features (
                        account_id, display_name, region, segment, credit_vnd,
                        confirmed_order_count, confirmed_total_vnd, open_credit_requests,
                        gold_version
                    )
                    VALUES (
                        %(account_id)s, %(display_name)s, %(region)s, %(segment)s, %(credit_vnd)s,
                        %(confirmed_order_count)s, %(confirmed_total_vnd)s, %(open_credit_requests)s,
                        %(gold_version)s
                    )
                    ON CONFLICT (account_id) DO UPDATE SET
                        display_name = EXCLUDED.display_name,
                        region = EXCLUDED.region,
                        segment = EXCLUDED.segment,
                        credit_vnd = EXCLUDED.credit_vnd,
                        confirmed_order_count = EXCLUDED.confirmed_order_count,
                        confirmed_total_vnd = EXCLUDED.confirmed_total_vnd,
                        open_credit_requests = EXCLUDED.open_credit_requests,
                        gold_version = EXCLUDED.gold_version
                    """,
                    payload,
                )
            conn.commit()
        conn.close()

    def _compute_cdc_delay_seconds(self) -> float:
        if not self.storage.table_exists("bronze/cdc"):
            return 0.0
        tbl = self.storage.read_delta("bronze/cdc")
        if tbl.num_rows == 0:
            return 0.0
        con = duckdb.connect()
        try:
            con.register("bronze_cdc", tbl)
            max_ms = con.execute("SELECT MAX(source_ms) FROM bronze_cdc WHERE source_ms > 0").fetchone()[0]
        finally:
            con.close()
        if not max_ms:
            return 0.0
        delay = time.time() - (float(max_ms) / 1000.0)
        return round(max(0.0, delay), 3)

    def step_publish(self, run_id: str) -> dict[str, Any]:
        inputs = ["gold/account_facts", "gold/region_summary"]
        self.lineage.emit(step="publish", event_type="START", run_id=run_id, inputs=inputs)
        try:
            approved_silver, approved_bronze_ver = self._require_approved_silver("publish", run_id)
            facts_dt = self.storage.open_delta("gold/account_facts")
            region_dt = self.storage.open_delta("gold/region_summary")
            gold_version = int(facts_dt.version())
            region_version = int(region_dt.version())

            receipt = self.storage.get_json("gold/build_receipt.json")
            if (
                not receipt
                or receipt.get("gold_version") != gold_version
                or receipt.get("silver_versions") != approved_silver
                or receipt.get("bronze_version") != approved_bronze_ver
            ):
                PIPELINE_CONTRACT_FAILURES_TOTAL.labels(dataset="gold", check="publish_contract_gate").inc()
                raise ContractViolationError(
                    message=(
                        f"Blocked 'publish': Gold version {gold_version} was not built from "
                        f"approved Silver versions {approved_silver}"
                    ),
                    failed=[
                        {
                            "id": "publish_requires_approved_gold",
                            "dataset": "gold",
                            "name": "Gold must be built from contract-approved Silver before publish",
                            "severity": "error",
                            "violations": 1,
                            "passed": False,
                            "gold_version": gold_version,
                            "receipt": receipt,
                            "approved_silver_versions": approved_silver,
                        }
                    ],
                    report_path="",
                    quarantine_path="",
                )

            rows = facts_dt.to_pyarrow_table().to_pylist()

            published_at = _utc_now_iso()
            published_epoch = time.time()
            cdc_delay = self._compute_cdc_delay_seconds()

            self._pg_publisher(rows, gold_version, published_at)

            bronze_ver = int(approved_bronze_ver)

            manifest = {
                "gold_version": gold_version,
                "region_summary_version": region_version,
                "bronze_version": bronze_ver,
                "silver_versions": approved_silver,
                "published_at": published_at,
                "published_epoch": round(published_epoch, 3),
                "cdc_delay_seconds": cdc_delay,
                "accounts_count": len(rows),
                "run_id": run_id,
                "confirmed_revenue_definition": "orders.status IN ('confirmed', 'paid')",
            }
            manifest_path = self.storage.put_json("manifests/latest.json", manifest)

            PIPELINE_GOLD_VERSION.set(gold_version)
            PIPELINE_PUBLISHED_SECONDS.set(published_epoch)
            PIPELINE_CDC_DELAY_SECONDS.set(cdc_delay)

            self.lineage.emit(
                step="publish",
                event_type="COMPLETE",
                run_id=run_id,
                inputs=inputs,
                outputs=[
                    {"name": "serving.account_features", "rowCount": len(rows), "version": gold_version},
                    {"name": "manifests/latest.json", "rowCount": 1, "version": gold_version},
                ],
            )
            return {"changed": True, **manifest, "manifest_path": manifest_path}
        except Exception as exc:
            self.lineage.emit(step="publish", event_type="FAIL", run_id=run_id, extra_facets={"error": str(exc)})
            raise

    # ------------------------------------------------------------------
    # DOCUMENTS PIPELINE: docs_bronze -> docs_silver -> docs_contract -> docs_embed
    # ------------------------------------------------------------------
    def step_docs_bronze(self, run_id: str) -> dict[str, Any]:
        src = self.settings.docs_source_path
        self.lineage.emit(step="docs_bronze", event_type="START", run_id=run_id, inputs=[str(src)])
        try:
            if not src.exists():
                raise FileNotFoundError(f"Policy documents JSON not found: {src}")
            raw_docs: list[dict[str, Any]] = json.loads(src.read_text(encoding="utf-8"))

            latest_revs: dict[str, tuple[str, str]] = {}
            if self.storage.table_exists("bronze/documents"):
                existing = self.storage.read_delta("bronze/documents")
                if existing.num_rows > 0:
                    con = duckdb.connect()
                    try:
                        con.register("b_docs", existing)
                        rows = con.execute(
                            """
                            WITH ranked AS (
                                SELECT doc_id, revision, op,
                                       ROW_NUMBER() OVER (PARTITION BY doc_id ORDER BY ingested_at DESC) AS rn
                                FROM b_docs
                            )
                            SELECT doc_id, revision, op FROM ranked WHERE rn = 1
                            """
                        ).fetchall()
                        latest_revs = {str(d): (str(rev), str(op)) for d, rev, op in rows}
                    finally:
                        con.close()

            now_iso = _utc_now_iso()
            to_append: list[dict[str, Any]] = []
            seen_ids: set[str] = set()

            for doc in raw_docs:
                doc_id = str(doc.get("id", ""))
                seen_ids.add(doc_id)
                canonical = json.dumps(doc, ensure_ascii=False, sort_keys=True)
                rev = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
                prev = latest_revs.get(doc_id)
                if prev is None or prev[0] != rev or prev[1] == "d":
                    to_append.append(
                        {
                            "doc_id": doc_id,
                            "revision": rev,
                            "op": "u" if prev is not None else "c",
                            "payload_json": canonical,
                            "ingested_at": now_iso,
                        }
                    )

            # Record deletes for documents removed from source JSON
            for old_id, (_, old_op) in latest_revs.items():
                if old_id not in seen_ids and old_op != "d":
                    to_append.append(
                        {
                            "doc_id": old_id,
                            "revision": "deleted",
                            "op": "d",
                            "payload_json": None,
                            "ingested_at": now_iso,
                        }
                    )

            if not to_append:
                current_docs_ver = (
                    int(self.storage.open_delta("bronze/documents").version())
                    if self.storage.table_exists("bronze/documents")
                    else None
                )
                docs_pub = self.storage.get_json("manifests/docs_latest.json")
                published_docs_ver = docs_pub.get("docs_bronze_version") if docs_pub else None
                pending_publish = current_docs_ver is not None and current_docs_ver != published_docs_ver
                self.lineage.emit(
                    step="docs_bronze",
                    event_type="COMPLETE",
                    run_id=run_id,
                    inputs=[str(src)],
                    outputs=[{"name": "bronze/documents", "rowCount": 0}],
                )
                return {
                    "changed": False,
                    "pending_publish": pending_publish,
                    "should_continue": pending_publish,
                    "rows": 0,
                }

            arrow_tbl = pa.Table.from_pylist(to_append, schema=BRONZE_DOCS_SCHEMA)
            ver = self.storage.write_delta("bronze/documents", arrow_tbl, mode="append")
            self.lineage.emit(
                step="docs_bronze",
                event_type="COMPLETE",
                run_id=run_id,
                inputs=[str(src)],
                outputs=[{"name": "bronze/documents", "rowCount": len(to_append), "version": ver}],
            )
            return {
                "changed": True,
                "pending_publish": True,
                "should_continue": True,
                "rows": len(to_append),
                "version": ver,
            }
        except Exception as exc:
            self.lineage.emit(step="docs_bronze", event_type="FAIL", run_id=run_id, extra_facets={"error": str(exc)})
            raise

    def step_docs_silver(self, run_id: str) -> dict[str, Any]:
        self.lineage.emit(step="docs_silver", event_type="START", run_id=run_id, inputs=["bronze/documents"])
        try:
            bronze_dt = self.storage.open_delta("bronze/documents")
            docs_bronze_ver = int(bronze_dt.version())
            bronze_tbl = bronze_dt.to_pyarrow_table()
            con = duckdb.connect()
            try:
                con.register("b_docs", bronze_tbl)
                latest_rows = con.execute(
                    """
                    WITH ranked AS (
                        SELECT doc_id, revision, op, payload_json,
                               ROW_NUMBER() OVER (PARTITION BY doc_id ORDER BY ingested_at DESC) AS rn
                        FROM b_docs
                    )
                    SELECT doc_id, revision, payload_json
                    FROM ranked
                    WHERE rn = 1 AND op != 'd' AND payload_json IS NOT NULL
                    ORDER BY doc_id
                    """
                ).fetchall()
            finally:
                con.close()

            parsed: list[dict[str, Any]] = []
            for doc_id, rev, payload_json in latest_rows:
                doc = json.loads(payload_json)
                parsed.append(
                    {
                        "id": str(doc.get("id", doc_id)),
                        "title": str(doc.get("title") or ""),
                        "category": str(doc.get("category") or ""),
                        "min_role": str(doc.get("min_role") or ""),
                        "content": str(doc.get("content") or ""),
                        "revision": str(rev),
                    }
                )

            arrow_tbl = pa.Table.from_pylist(parsed, schema=SILVER_DOCS_SCHEMA)
            ver = self.storage.write_delta("silver/documents", arrow_tbl, mode="overwrite")
            self.storage.put_json(
                "silver/docs_build_receipt.json",
                {
                    "docs_bronze_version": docs_bronze_ver,
                    "silver_documents_version": int(ver),
                    "run_id": run_id,
                    "built_at": _utc_now_iso(),
                },
            )
            self.lineage.emit(
                step="docs_silver",
                event_type="COMPLETE",
                run_id=run_id,
                inputs=["bronze/documents"],
                outputs=[{"name": "silver/documents", "rowCount": len(parsed), "version": ver}],
            )
            return {
                "changed": True,
                "docs_bronze_version": docs_bronze_ver,
                "rows": len(parsed),
                "version": ver,
            }
        except Exception as exc:
            self.lineage.emit(step="docs_silver", event_type="FAIL", run_id=run_id, extra_facets={"error": str(exc)})
            raise

    def step_docs_contract(self, run_id: str) -> dict[str, Any]:
        docs_ver = int(self.storage.open_delta("silver/documents").version())
        docs_receipt = self.storage.get_json("silver/docs_build_receipt.json")
        if (
            not docs_receipt
            or docs_receipt.get("silver_documents_version") != docs_ver
            or docs_receipt.get("docs_bronze_version") is None
        ):
            raise RuntimeError(
                f"Missing or stale silver/docs_build_receipt.json for silver/documents version {docs_ver}; run 'docs_silver' first"
            )
        docs_bronze_ver = int(docs_receipt["docs_bronze_version"])
        result = self._run_contract(
            step_name="docs_contract",
            run_id=run_id,
            contract_path=self.settings.docs_contract_path,
            tables={"silver_documents": "silver/documents"},
        )
        self.storage.put_json(
            "contracts/docs_approved.json",
            {
                "approved": True,
                "silver_documents_version": docs_ver,
                "docs_bronze_version": docs_bronze_ver,
                "run_id": run_id,
                "approved_at": _utc_now_iso(),
                "report_path": result["report_path"],
            },
        )
        result["silver_documents_version"] = docs_ver
        result["docs_bronze_version"] = docs_bronze_ver
        return result

    def _default_embed_texts(self, texts: list[str]) -> list[list[float]]:
        headers = {"Content-Type": "application/json"}
        if self.settings.litellm_api_key:
            headers["Authorization"] = f"Bearer {self.settings.litellm_api_key}"

        vectors: list[list[float]] = []
        batch_size = max(1, self.settings.embed_batch_size)
        with httpx.Client(timeout=60.0) as client:
            for start in range(0, len(texts), batch_size):
                chunk = texts[start : start + batch_size]
                resp = client.post(
                    f"{self.settings.litellm_url}/v1/embeddings",
                    headers=headers,
                    json={"model": self.settings.embed_model, "input": chunk},
                )
                resp.raise_for_status()
                body = resp.json()
                data = sorted(body["data"], key=lambda item: item["index"])
                for item in data:
                    vec = item["embedding"]
                    if len(vec) != self.settings.embed_dim:
                        raise ValueError(
                            f"Embedding dimension mismatch: expected {self.settings.embed_dim}, got {len(vec)}"
                        )
                    vectors.append([float(x) for x in vec])
        return vectors

    def _default_qdrant_sync(self, docs: list[dict[str, Any]], vectors: list[list[float]]) -> dict[str, int]:
        headers = {"Content-Type": "application/json"}
        if self.settings.qdrant_api_key:
            headers["api-key"] = self.settings.qdrant_api_key

        col = self.settings.qdrant_collection
        base = self.settings.qdrant_url

        with httpx.Client(timeout=30.0) as client:
            # 1. Ensure collection exists (384-dim cosine)
            get_resp = client.get(f"{base}/collections/{col}", headers=headers)
            if get_resp.status_code == 404:
                create_resp = client.put(
                    f"{base}/collections/{col}",
                    headers=headers,
                    json={"vectors": {"size": self.settings.embed_dim, "distance": "Cosine"}},
                )
                create_resp.raise_for_status()
            else:
                get_resp.raise_for_status()

            # 2. Ensure keyword payload indexes exist: doc_id, category, min_role
            for field in ("doc_id", "category", "min_role"):
                idx_resp = client.put(
                    f"{base}/collections/{col}/index",
                    headers=headers,
                    json={"field_name": field, "field_schema": "keyword"},
                )
                idx_resp.raise_for_status()

            # 3. Upsert points in batches
            points = []
            valid_point_ids: set[str] = set()
            for doc, vec in zip(docs, vectors):
                pid = deterministic_doc_point_id(doc["id"])
                valid_point_ids.add(pid)
                points.append(
                    {
                        "id": pid,
                        "vector": vec,
                        "payload": {
                            "doc_id": doc["id"],
                            "id": doc["id"],
                            "title": doc["title"],
                            "category": doc["category"],
                            "min_role": doc["min_role"],
                            "content": doc["content"],
                            "revision": doc["revision"],
                        },
                    }
                )

            if points:
                upsert_resp = client.put(
                    f"{base}/collections/{col}/points?wait=true",
                    headers=headers,
                    json={"points": points},
                )
                upsert_resp.raise_for_status()

            # 4. Delete stale points not present in Silver
            stale_ids: list[str] = []
            next_offset = None
            while True:
                scroll_body: dict[str, Any] = {"limit": 256, "with_payload": False, "with_vector": False}
                if next_offset is not None:
                    scroll_body["offset"] = next_offset
                scroll_resp = client.post(
                    f"{base}/collections/{col}/points/scroll",
                    headers=headers,
                    json=scroll_body,
                )
                scroll_resp.raise_for_status()
                res = scroll_resp.json().get("result", {})
                for pt in res.get("points", []):
                    pid = str(pt["id"])
                    if pid not in valid_point_ids:
                        stale_ids.append(pid)
                next_offset = res.get("next_page_offset")
                if next_offset is None:
                    break

            if stale_ids:
                del_resp = client.post(
                    f"{base}/collections/{col}/points/delete?wait=true",
                    headers=headers,
                    json={"points": stale_ids},
                )
                del_resp.raise_for_status()

        return {"upserted": len(points), "deleted": len(stale_ids)}

    def step_docs_embed(self, run_id: str) -> dict[str, Any]:
        self.lineage.emit(step="docs_embed", event_type="START", run_id=run_id, inputs=["silver/documents"])
        try:
            docs_ver = int(self.storage.open_delta("silver/documents").version())
            approval = self.storage.get_json("contracts/docs_approved.json")
            if (
                not approval
                or not approval.get("approved")
                or approval.get("silver_documents_version") != docs_ver
                or approval.get("docs_bronze_version") is None
            ):
                PIPELINE_CONTRACT_FAILURES_TOTAL.labels(dataset="documents", check="docs_embed_contract_gate").inc()
                raise ContractViolationError(
                    message=f"Blocked 'docs_embed': silver/documents version {docs_ver} has not passed docs_contract",
                    failed=[
                        {
                            "id": "docs_embed_requires_approved_silver",
                            "dataset": "documents",
                            "name": "silver/documents must pass docs_contract before embedding",
                            "severity": "error",
                            "violations": 1,
                            "passed": False,
                            "current_version": docs_ver,
                            "approved_version": approval.get("silver_documents_version") if approval else None,
                        }
                    ],
                    report_path="",
                    quarantine_path="",
                )

            docs_bronze_ver = int(approval["docs_bronze_version"])
            docs_tbl = self.storage.read_delta("silver/documents", version=docs_ver)
            docs = docs_tbl.to_pylist()
            texts = [f"{d['title']}\n\n{d['content']}" for d in docs]
            vectors = self._embedder(texts)
            if len(vectors) != len(docs):
                raise ValueError(f"Expected {len(docs)} embeddings, got {len(vectors)}")
            for vec in vectors:
                if len(vec) != self.settings.embed_dim:
                    raise ValueError(f"Embedding dimension mismatch: expected {self.settings.embed_dim}, got {len(vec)}")

            stats = self._qdrant_syncer(docs, vectors)
            self.storage.put_json(
                "manifests/docs_latest.json",
                {
                    "docs_bronze_version": docs_bronze_ver,
                    "silver_documents_version": docs_ver,
                    "collection": self.settings.qdrant_collection,
                    "upserted": stats["upserted"],
                    "deleted": stats["deleted"],
                    "published_at": _utc_now_iso(),
                    "run_id": run_id,
                },
            )
            self.lineage.emit(
                step="docs_embed",
                event_type="COMPLETE",
                run_id=run_id,
                inputs=["silver/documents"],
                outputs=[{"name": f"qdrant/{self.settings.qdrant_collection}", "rowCount": stats["upserted"]}],
            )
            return {"changed": True, "collection": self.settings.qdrant_collection, **stats}
        except Exception as exc:
            self.lineage.emit(step="docs_embed", event_type="FAIL", run_id=run_id, extra_facets={"error": str(exc)})
            raise

    # ------------------------------------------------------------------
    # READ / QUERY APIS (always respect published Gold manifest version!)
    # ------------------------------------------------------------------
    def get_publication(self) -> dict[str, Any] | None:
        return self.storage.get_json("manifests/latest.json")

    def get_account_fact(self, account_id: str) -> dict[str, Any] | None:
        pub = self.get_publication()
        if pub is None:
            return None
        gold_version = int(pub["gold_version"])
        tbl = self.storage.read_delta("gold/account_facts", version=gold_version)
        con = duckdb.connect()
        try:
            con.register("gold_facts", tbl)
            cur = con.execute("SELECT * FROM gold_facts WHERE account_id = ?", [account_id])
            row = cur.fetchone()
            if row is None:
                return None
            cols = [d[0] for d in cur.description]
            record = dict(zip(cols, row))
            record["gold_version"] = gold_version
            record["published_at"] = pub.get("published_at")
            return record
        finally:
            con.close()

    def get_region_summary(self) -> dict[str, Any] | None:
        pub = self.get_publication()
        if pub is None:
            return None
        gold_version = int(pub["gold_version"])
        region_version = int(pub.get("region_summary_version", gold_version))
        tbl = self.storage.read_delta("gold/region_summary", version=region_version)
        return {
            "gold_version": gold_version,
            "published_at": pub.get("published_at"),
            "rows": tbl.to_pylist(),
        }

    def get_tables_status(self) -> dict[str, Any]:
        tracked = [
            "bronze/cdc",
            "silver/accounts",
            "silver/orders",
            "silver/credit_requests",
            "gold/account_facts",
            "gold/region_summary",
            "bronze/documents",
            "silver/documents",
        ]
        # Top-level table keys match scripts/lab.py & scripts/verify.py:
        # e.g. pipeline("/tables")["bronze/cdc"]["rows"]
        result: dict[str, Any] = {name: self.storage.delta_info(name) for name in tracked}
        result["publication"] = self.get_publication()
        return result
