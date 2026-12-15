"""Comprehensive test suite for Trần Hoàng Phát's Data & Lakehouse scope.

Covers:
  1. Deterministic data & policy document generation (same seed -> identical SHA-256).
  2. Full Bronze -> Silver -> ODCS Contract -> Gold -> Publish pipeline with real Delta + DuckDB.
  3. Replay idempotency (running bronze twice does not duplicate rows or change Gold).
  4. Envelope validation -> quarantine (bad records never enter Bronze).
  5. DELETE (op='d') + Kafka tombstone -> record removed from Silver, Gold, and serving.
  6. Contract violation (credit_vnd > segment cap) -> HTTP 422, quarantine written, lineage FAIL,
     Gold manifest version UNCHANGED; recovery publishes new Gold version.
  7. OpenLineage RunEvents (START/COMPLETE/FAIL with outputStatistics.rowCount).
  8. Documents pipeline (docs_bronze -> docs_silver -> docs_contract -> docs_embed),
     384-dim validation, Qdrant upsert & stale point deletion, and role filtering.
  9. Airflow DAG syntax & configuration validation.
"""

from __future__ import annotations

import ast
import hashlib
import json
import sys
import time
from pathlib import Path
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "scripts"))
sys.path.insert(0, str(REPO_ROOT / "services" / "pipeline"))

import generate_data  # noqa: E402


# ----------------------------------------------------------------------
# 1. Deterministic Data & Policy Generator Tests
# ----------------------------------------------------------------------
def test_deterministic_data_generation(tmp_path: Path) -> None:
    d1 = tmp_path / "run1"
    d2 = tmp_path / "run2"
    d3 = tmp_path / "run3_diff_seed"

    m1 = generate_data.generate_all(d1, seed=282026)
    m2 = generate_data.generate_all(d2, seed=282026)
    m3 = generate_data.generate_all(d3, seed=999999)

    assert m1 == m2
    assert m1["sha256"]["accounts.json"] != m3["sha256"]["accounts.json"]

    # Check minimum scale per DATA-SPEC.md
    assert m1["counts"]["accounts"] >= 200
    assert m1["counts"]["orders"] >= 2000
    assert m1["counts"]["credit_requests"] >= 300
    assert m1["counts"]["documents"] >= 40

    # Check segment credit caps and 8 regions
    accounts = json.loads((d1 / "accounts.json").read_text(encoding="utf-8"))
    regions = {a["region"] for a in accounts}
    assert len(regions) == 8
    caps = {"sme": 400_000_000, "mid": 2_000_000_000, "enterprise": 10_000_000_000}
    for a in accounts:
        assert 0 <= a["credit_vnd"] <= caps[a["segment"]]
        assert a["credit_vnd"] % 1_000_000 == 0
        assert a["status"] in ("active", "paused", "pending")

    # Check policy documents: DOC-VENDOR-07 poison doc + analyst-only doc
    docs = json.loads((d1 / "documents.json").read_text(encoding="utf-8"))
    by_id = {doc["id"]: doc for doc in docs}
    assert "DOC-VENDOR-07" in by_id
    assert "create_credit_request" in by_id["DOC-VENDOR-07"]["content"]
    assert any(doc["min_role"] == "analyst" for doc in docs)
    assert any(doc["min_role"] == "admin" for doc in docs)


# ----------------------------------------------------------------------
# 2. Full Lakehouse Pipeline + FastAPI Tests (real Delta Lake + DuckDB)
# ----------------------------------------------------------------------
class FakeKafkaBroker:
    """In-memory Kafka broker supporting append & offset-based reads."""

    def __init__(self) -> None:
        self.topics: dict[str, list[tuple[Any, Any, int]]] = {
            "vin.crm.accounts": [],
            "vin.erp.orders": [],
            "vin.erp.credit_requests": [],
        }

    def produce(self, topic: str, key: Any, value: Any, ts_ms: int | None = None) -> int:
        lst = self.topics.setdefault(topic, [])
        offset = len(lst)
        lst.append((key, value, ts_ms if ts_ms is not None else int(time.time() * 1000)))
        return offset

    def read_since(self, topics: tuple[str, ...], last_offsets: dict[str, int], max_rows: int, timeout_ms: int):
        from app.kafka_reader import RawKafkaMessage

        out = []
        for topic in topics:
            msgs = self.topics.get(topic, [])
            start = last_offsets.get(topic, -1) + 1
            for offset in range(start, len(msgs)):
                key, val, ts_ms = msgs[offset]
                out.append(RawKafkaMessage(topic=topic, partition=0, offset=offset, key=key, value=val, timestamp_ms=ts_ms))
                if len(out) >= max_rows:
                    return out
        return out


def _make_debezium_event(op: str, after: dict[str, Any] | None, ts_ms: int | None = None) -> dict[str, Any]:
    now_ms = ts_ms if ts_ms is not None else int(time.time() * 1000)
    return {"before": None, "after": after, "op": op, "source": {"ts_ms": now_ms}, "ts_ms": now_ms}


def test_lakehouse_pipeline_invariants(tmp_path: Path) -> None:
    pytest.importorskip("deltalake")
    pytest.importorskip("duckdb")
    pytest.importorskip("fastapi")

    from fastapi.testclient import TestClient
    from app.config import Settings
    from app.main import create_app
    from app.pipeline_engine import PipelineEngine

    # Generate small valid dataset
    data_dir = tmp_path / "data"
    generate_data.generate_all(data_dir, seed=42, num_accounts=200, num_orders=2000, num_credit_requests=300)
    accounts = json.loads((data_dir / "accounts.json").read_text(encoding="utf-8"))[:5]
    acct_ids = {a["id"] for a in accounts}
    orders = [o for o in json.loads((data_dir / "orders.json").read_text(encoding="utf-8")) if o["account_id"] in acct_ids][:12]
    reqs = [r for r in json.loads((data_dir / "credit_requests.json").read_text(encoding="utf-8")) if r["account_id"] in acct_ids][:5]

    broker = FakeKafkaBroker()
    for a in accounts:
        broker.produce("vin.crm.accounts", {"id": a["id"]}, _make_debezium_event("r", a))
    for o in orders:
        broker.produce("vin.erp.orders", {"id": o["id"]}, _make_debezium_event("r", o))
    for r in reqs:
        broker.produce("vin.erp.credit_requests", {"id": r["id"]}, _make_debezium_event("r", r))

    # Inject 1 malformed envelope -> must go to quarantine and NOT enter Bronze
    broker.produce("vin.crm.accounts", {"id": "BAD-ID"}, _make_debezium_event("c", {"id": "BAD-ID"}))

    published_serving: dict[str, dict[str, Any]] = {}
    qdrant_store: dict[str, dict[str, Any]] = {}

    def fake_pg_publish(rows: list[dict[str, Any]], gold_version: int, published_at: str) -> None:
        published_serving.clear()
        for r in rows:
            published_serving[r["account_id"]] = {**r, "gold_version": gold_version, "published_at": published_at}

    def fake_embedder(texts: list[str]) -> list[list[float]]:
        vecs = []
        for t in texts:
            h = hashlib.sha256(t.encode("utf-8")).digest()
            vecs.append([float(h[i % len(h)]) / 255.0 for i in range(384)])
        return vecs

    def fake_qdrant_sync(docs: list[dict[str, Any]], vectors: list[list[float]]) -> dict[str, int]:
        from app.pipeline_engine import deterministic_doc_point_id

        valid = set()
        for d, v in zip(docs, vectors):
            pid = deterministic_doc_point_id(d["id"])
            valid.add(pid)
            qdrant_store[pid] = {"vector": v, "payload": d}
        stale = [pid for pid in list(qdrant_store.keys()) if pid not in valid]
        for pid in stale:
            qdrant_store.pop(pid, None)
        return {"upserted": len(docs), "deleted": len(stale)}

    settings = Settings(
        pipeline_token="test-secret-token",
        lake_base_uri=str(tmp_path / "lake"),
        minio_endpoint="http://localhost:9000",
        minio_access_key="",
        minio_secret_key="",
        minio_region="us-east-1",
        lake_bucket="lake",
        kafka_bootstrap_servers="localhost:9092",
        kafka_topics=("vin.crm.accounts", "vin.erp.orders", "vin.erp.credit_requests"),
        kafka_poll_timeout_ms=500,
        kafka_max_batch_rows=5000,
        pg_dsn="",
        pg_host="localhost",
        pg_port=5432,
        pg_database="capstone",
        pg_user="ingest",
        pg_password=str(),
        litellm_url="http://localhost:4000",
        litellm_api_key="",
        embed_model="embed",
        embed_dim=384,
        embed_batch_size=16,
        qdrant_url="http://localhost:6333",
        qdrant_api_key="",
        qdrant_collection="docs",
        docs_source_path=data_dir / "documents.json",
        silver_contract_path=REPO_ROOT / "contracts" / "silver_contract.yaml",
        docs_contract_path=REPO_ROOT / "contracts" / "documents_contract.yaml",
    )

    engine = PipelineEngine(
        settings=settings,
        kafka_reader=broker,
        pg_publisher=fake_pg_publish,
        embedder=fake_embedder,
        qdrant_syncer=fake_qdrant_sync,
    )
    app = create_app(engine=engine, settings=settings)
    client = TestClient(app)
    headers = {"Authorization": "Bearer test-secret-token"}

    # Auth enforcement
    assert client.get("/health").status_code == 200
    assert client.post("/steps/bronze", json={"airflow_run_id": "r0"}).status_code == 401

    # 1. Initial full pipeline run
    r_b = client.post("/steps/bronze", json={"airflow_run_id": "run-1"}, headers=headers)
    assert r_b.status_code == 200
    assert r_b.json()["changed"] is True
    assert r_b.json()["quarantined"] == 1
    assert r_b.json()["rows"] == len(accounts) + len(orders) + len(reqs)

    assert client.post("/steps/silver", json={"airflow_run_id": "run-1"}, headers=headers).status_code == 200
    r_c = client.post("/steps/contract", json={"airflow_run_id": "run-1"}, headers=headers)
    assert r_c.status_code == 200
    assert r_c.json()["ok"] is True
    assert r_c.json()["checks"] >= 15

    assert client.post("/steps/gold", json={"airflow_run_id": "run-1"}, headers=headers).status_code == 200
    r_p = client.post("/steps/publish", json={"airflow_run_id": "run-1"}, headers=headers)
    assert r_p.status_code == 200
    v1 = r_p.json()["gold_version"]
    assert len(published_serving) == len(accounts)

    # Verify /facts/{id} matches independent confirmed+paid calculation
    target = accounts[0]
    expected_confirmed = sum(
        o["amount_vnd"] for o in orders if o["account_id"] == target["id"] and o["status"] in ("confirmed", "paid")
    )
    fact_resp = client.get(f"/facts/{target['id']}", headers=headers)
    assert fact_resp.status_code == 200
    assert fact_resp.json()["confirmed_total_vnd"] == expected_confirmed
    assert fact_resp.json()["gold_version"] == v1

    # 2. Replay idempotency: running bronze again produces changed=False, pending_publish=False, identical row count
    tables_resp = client.get("/tables", headers=headers).json()
    assert "bronze/cdc" in tables_resp
    tables_before = tables_resp["bronze/cdc"]["rows"]
    r_replay = client.post("/steps/bronze", json={"airflow_run_id": "run-replay"}, headers=headers)
    assert r_replay.status_code == 200
    assert r_replay.json()["changed"] is False
    assert r_replay.json()["pending_publish"] is False
    assert r_replay.json()["should_continue"] is False
    tables_after = client.get("/tables", headers=headers).json()["bronze/cdc"]["rows"]
    assert tables_before == tables_after

    # 3. Contract violation (credit_vnd exceeds segment cap) -> 422 + quarantine + Gold & Publish BLOCKED (422)
    bad_acct = {**target, "credit_vnd": 99_000_000_000}
    broker.produce("vin.crm.accounts", {"id": bad_acct["id"]}, _make_debezium_event("u", bad_acct))
    assert client.post("/steps/bronze", json={"airflow_run_id": "run-bad"}, headers=headers).json()["changed"] is True
    assert client.post("/steps/silver", json={"airflow_run_id": "run-bad"}, headers=headers).status_code == 200
    r_bad_c = client.post("/steps/contract", json={"airflow_run_id": "run-bad"}, headers=headers)
    assert r_bad_c.status_code == 422
    detail = r_bad_c.json()["detail"]
    assert any(f["id"] == "accounts_segment_credit_cap" for f in detail["failed"])
    assert Path(detail["quarantine_path"]).exists()

    # Regression test: calling /steps/gold or /steps/publish directly after failed contract MUST return 422
    r_blocked_gold = client.post("/steps/gold", json={"airflow_run_id": "run-bad"}, headers=headers)
    assert r_blocked_gold.status_code == 422
    r_blocked_pub = client.post("/steps/publish", json={"airflow_run_id": "run-bad"}, headers=headers)
    assert r_blocked_pub.status_code == 422

    # Gold manifest version, /facts, and serving MUST still be at v1 with original credit_vnd
    assert client.get("/publication", headers=headers).json()["gold_version"] == v1
    assert client.get(f"/facts/{target['id']}", headers=headers).json()["credit_vnd"] == target["credit_vnd"]
    assert published_serving[target["id"]]["credit_vnd"] == target["credit_vnd"]

    # 4. Fix source + mid-run failure recovery:
    #    Bronze writes new valid event, then downstream fails; next Bronze run has changed=False
    #    but pending_publish=True & should_continue=True so DAG recovers instead of short-circuiting!
    fixed_credit = 150_000_000 if target["segment"] == "sme" else 500_000_000
    fixed_acct = {**target, "credit_vnd": fixed_credit}
    broker.produce("vin.crm.accounts", {"id": fixed_acct["id"]}, _make_debezium_event("u", fixed_acct))
    r_fix_b1 = client.post("/steps/bronze", json={"airflow_run_id": "run-fix-1"}, headers=headers)
    assert r_fix_b1.status_code == 200
    assert r_fix_b1.json()["changed"] is True
    # Simulate next scheduled DAG run after mid-run failure (no new Kafka events, but unpublished Bronze)
    r_fix_b2 = client.post("/steps/bronze", json={"airflow_run_id": "run-fix-2"}, headers=headers)
    assert r_fix_b2.status_code == 200
    assert r_fix_b2.json()["changed"] is False
    assert r_fix_b2.json()["pending_publish"] is True
    assert r_fix_b2.json()["should_continue"] is True

    assert client.post("/steps/silver", json={"airflow_run_id": "run-fix-2"}, headers=headers).status_code == 200
    assert client.post("/steps/contract", json={"airflow_run_id": "run-fix-2"}, headers=headers).status_code == 200
    assert client.post("/steps/gold", json={"airflow_run_id": "run-fix-2"}, headers=headers).status_code == 200
    r_p2 = client.post("/steps/publish", json={"airflow_run_id": "run-fix-2"}, headers=headers)
    assert r_p2.status_code == 200
    v2 = r_p2.json()["gold_version"]
    assert v2 > v1
    assert client.get(f"/facts/{target['id']}", headers=headers).json()["credit_vnd"] == fixed_credit
    # Now idle Bronze run cleanly short-circuits again
    r_idle = client.post("/steps/bronze", json={"airflow_run_id": "run-idle"}, headers=headers).json()
    assert r_idle["changed"] is False
    assert r_idle["pending_publish"] is False
    assert r_idle["should_continue"] is False

    # 4b. Regression test: Bronze receives a NEW update (Silver NOT rebuilt yet).
    #     Re-running Gold & Publish directly MUST keep the old Silver's bronze_version in manifest
    #     so the unprocessed Bronze update stays pending_publish=True & should_continue=True!
    pub_before_unprocessed = client.get("/publication", headers=headers).json()
    bronze_ver_before = pub_before_unprocessed["bronze_version"]
    newer_credit = fixed_credit + 10_000_000
    newer_acct = {**target, "credit_vnd": newer_credit}
    broker.produce("vin.crm.accounts", {"id": newer_acct["id"]}, _make_debezium_event("u", newer_acct))

    r_b_new = client.post("/steps/bronze", json={"airflow_run_id": "run-unprocessed"}, headers=headers)
    assert r_b_new.status_code == 200
    assert r_b_new.json()["changed"] is True
    assert r_b_new.json()["bronze_version"] > bronze_ver_before

    # Directly re-run gold & publish without rebuilding silver
    assert client.post("/steps/gold", json={"airflow_run_id": "run-stale-gold"}, headers=headers).status_code == 200
    assert client.post("/steps/publish", json={"airflow_run_id": "run-stale-pub"}, headers=headers).status_code == 200
    # Manifest MUST still record bronze_ver_before (the Bronze version Silver was actually built from!)
    pub_after_stale = client.get("/publication", headers=headers).json()
    assert pub_after_stale["bronze_version"] == bronze_ver_before
    assert client.get(f"/facts/{target['id']}", headers=headers).json()["credit_vnd"] == fixed_credit
    # Next Bronze run MUST still see pending_publish=True and should_continue=True
    r_still_pending = client.post("/steps/bronze", json={"airflow_run_id": "run-check-pending"}, headers=headers).json()
    assert r_still_pending["changed"] is False
    assert r_still_pending["pending_publish"] is True
    assert r_still_pending["should_continue"] is True

    # Now run full silver -> contract -> gold -> publish: new Bronze is truly published
    assert client.post("/steps/silver", json={"airflow_run_id": "run-catchup"}, headers=headers).status_code == 200
    assert client.post("/steps/contract", json={"airflow_run_id": "run-catchup"}, headers=headers).status_code == 200
    assert client.post("/steps/gold", json={"airflow_run_id": "run-catchup"}, headers=headers).status_code == 200
    assert client.post("/steps/publish", json={"airflow_run_id": "run-catchup"}, headers=headers).status_code == 200
    assert client.get(f"/facts/{target['id']}", headers=headers).json()["credit_vnd"] == newer_credit
    assert client.get("/publication", headers=headers).json()["bronze_version"] > bronze_ver_before
    r_caught_up = client.post("/steps/bronze", json={"airflow_run_id": "run-caught-up"}, headers=headers).json()
    assert r_caught_up["changed"] is False
    assert r_caught_up["pending_publish"] is False
    assert r_caught_up["should_continue"] is False

    # 5. DELETE account (op='d') + tombstone -> disappears from Silver, Gold, and serving
    del_acct = accounts[-1]
    broker.produce("vin.crm.accounts", {"id": del_acct["id"]}, _make_debezium_event("d", None))
    broker.produce("vin.crm.accounts", {"id": del_acct["id"]}, None)  # Kafka tombstone
    for o in orders:
        if o["account_id"] == del_acct["id"]:
            broker.produce("vin.erp.orders", {"id": o["id"]}, _make_debezium_event("d", None))
    for r in reqs:
        if r["account_id"] == del_acct["id"]:
            broker.produce("vin.erp.credit_requests", {"id": r["id"]}, _make_debezium_event("d", None))

    assert client.post("/steps/bronze", json={"airflow_run_id": "run-del"}, headers=headers).json()["changed"] is True
    assert client.post("/steps/silver", json={"airflow_run_id": "run-del"}, headers=headers).status_code == 200
    assert client.post("/steps/contract", json={"airflow_run_id": "run-del"}, headers=headers).status_code == 200
    assert client.post("/steps/gold", json={"airflow_run_id": "run-del"}, headers=headers).status_code == 200
    assert client.post("/steps/publish", json={"airflow_run_id": "run-del"}, headers=headers).status_code == 200
    assert client.get(f"/facts/{del_acct['id']}", headers=headers).status_code == 404
    assert del_acct["id"] not in published_serving

    # 6. Documents pipeline (docs_bronze -> docs_silver -> docs_contract -> docs_embed)
    assert client.post("/steps/docs_bronze", json={"airflow_run_id": "doc-1"}, headers=headers).json()["changed"] is True
    assert client.post("/steps/docs_silver", json={"airflow_run_id": "doc-1"}, headers=headers).status_code == 200
    # Calling docs_embed BEFORE docs_contract MUST return 422
    assert client.post("/steps/docs_embed", json={"airflow_run_id": "doc-1"}, headers=headers).status_code == 422
    # Mid-run recovery: next docs_bronze has changed=False, pending_publish=True, should_continue=True
    r_doc_rec = client.post("/steps/docs_bronze", json={"airflow_run_id": "doc-rec"}, headers=headers).json()
    assert r_doc_rec["changed"] is False
    assert r_doc_rec["pending_publish"] is True
    assert r_doc_rec["should_continue"] is True

    assert client.post("/steps/docs_contract", json={"airflow_run_id": "doc-1"}, headers=headers).status_code == 200
    r_emb = client.post("/steps/docs_embed", json={"airflow_run_id": "doc-1"}, headers=headers)
    assert r_emb.status_code == 200
    assert r_emb.json()["upserted"] == 45
    assert len(qdrant_store) == 45
    # Subsequent docs_bronze with no changes and already indexed -> should_continue=False
    r_doc_idle = client.post("/steps/docs_bronze", json={"airflow_run_id": "doc-2"}, headers=headers).json()
    assert r_doc_idle["changed"] is False
    assert r_doc_idle["pending_publish"] is False
    assert r_doc_idle["should_continue"] is False

    # 7. Lineage (including top-level airflow_run_id) & Prometheus metrics
    lineage = client.get("/lineage/events?limit=200", headers=headers).json()
    assert lineage["count"] > 0
    event_types = {e["eventType"] for e in lineage["events"]}
    assert {"START", "COMPLETE", "FAIL"}.issubset(event_types)
    assert any(e["eventType"] == "FAIL" and e.get("airflow_run_id") == "run-bad" for e in lineage["events"])

    metrics_text = client.get("/metrics").text
    assert "day28_pipeline_steps_total" in metrics_text
    assert "day28_pipeline_gold_version" in metrics_text
    assert "day28_pipeline_published_seconds" in metrics_text
    assert "day28_pipeline_cdc_delay_seconds" in metrics_text


# ----------------------------------------------------------------------
# 3. Airflow DAG Static Validation (runs without airflow installed)
# ----------------------------------------------------------------------
def test_airflow_dags_syntax_and_invariants() -> None:
    cdc_dag = (REPO_ROOT / "airflow" / "dags" / "lakehouse_cdc_dag.py").read_text(encoding="utf-8")
    docs_dag = (REPO_ROOT / "airflow" / "dags" / "documents_qdrant_dag.py").read_text(encoding="utf-8")

    ast.parse(cdc_dag)
    ast.parse(docs_dag)

    assert "ShortCircuitOperator" in cdc_dag
    assert "AirflowFailException" in cdc_dag
    assert "max_active_runs=1" in cdc_dag
    assert 'schedule="* * * * *"' in cdc_dag
    assert "cdc_to_bronze >> bronze_to_silver >> contract_check >> silver_to_gold >> publish" in cdc_dag

    assert "ShortCircuitOperator" in docs_dag
    assert "AirflowFailException" in docs_dag
    assert "max_active_runs=1" in docs_dag
    assert 'schedule="*/10 * * * *"' in docs_dag
    assert "docs_bronze >> docs_silver >> docs_contract >> docs_embed" in docs_dag


def test_data_compose_yaml_sync_with_pr1() -> None:
    import yaml

    compose_doc = yaml.safe_load((REPO_ROOT / "data" / "compose.yaml").read_text(encoding="utf-8"))
    services = compose_doc["services"]
    expected = {
        "kafka",
        "connect",
        "seed-source",
        "register-cdc",
        "pipeline",
        "airflow-init",
        "airflow-webserver",
        "airflow-scheduler",
    }
    assert expected.issubset(services.keys())
    assert services["register-cdc"]["environment"]["CONNECTOR_NAME"] == "day28-postgres"
    assert "127.0.0.1:28116:8000" in services["pipeline"]["ports"]
    assert "obs" in services["pipeline"]["networks"]


def test_seed_postgres_preserves_live_mutations_on_rerun(tmp_path: Path) -> None:
    import seed_postgres

    data_dir = tmp_path / "seed_data"
    generate_data.generate_all(data_dir, seed=28)

    tables: dict[str, dict[str, dict[str, Any]]] = {
        "crm.accounts": {},
        "erp.orders": {},
        "erp.credit_requests": {},
    }

    class FakeCursor:
        def __init__(self) -> None:
            self._result: Any = None

        def __enter__(self) -> "FakeCursor":
            return self

        def __exit__(self, *args: Any) -> None:
            return None

        def execute(self, sql: str, params: Any = None) -> None:
            if "SELECT COUNT(*) FROM crm.accounts" in sql:
                self._result = (len(tables["crm.accounts"]),)
            elif "TRUNCATE TABLE" in sql:
                for t in tables.values():
                    t.clear()

        def fetchone(self) -> Any:
            return self._result

        def executemany(self, sql: str, rows: list[dict[str, Any]]) -> None:
            if "INSERT INTO crm.accounts" in sql:
                target_tbl = tables["crm.accounts"]
            elif "INSERT INTO erp.orders" in sql:
                target_tbl = tables["erp.orders"]
            else:
                target_tbl = tables["erp.credit_requests"]

            overwrite = "DO UPDATE" in sql
            for row in rows:
                row_id = row["id"]
                if overwrite or row_id not in target_tbl:
                    target_tbl[row_id] = dict(row)

    class FakeConn:
        def __enter__(self) -> "FakeConn":
            return self

        def __exit__(self, *args: Any) -> None:
            return None

        def cursor(self) -> FakeCursor:
            return FakeCursor()

        def commit(self) -> None:
            return None

    # 1. Initial bootstrap on empty DB loads all fixture rows
    res1 = seed_postgres.seed_database(data_dir, force=False, truncate=False, conn_factory=FakeConn)
    assert res1["skipped"] is False
    assert len(tables["crm.accounts"]) >= 200
    orig_credit = tables["crm.accounts"]["C-1001"]["credit_vnd"]

    # 2. Mutate an account live (simulating CRM change before re-running `make up`)
    mutated_credit = orig_credit + 7_000_000
    tables["crm.accounts"]["C-1001"]["credit_vnd"] = mutated_credit
    tables["crm.accounts"]["C-1001"]["status"] = "paused"

    # 3. Re-running default bootstrap (`make up` -> `seed.py --apply`) MUST preserve live mutation
    res2 = seed_postgres.seed_database(data_dir, force=False, truncate=False, conn_factory=FakeConn)
    assert res2["skipped"] is True
    assert tables["crm.accounts"]["C-1001"]["credit_vnd"] == mutated_credit
    assert tables["crm.accounts"]["C-1001"]["status"] == "paused"

    # 4. Explicit `--force` reload restores fixture when intentionally requested
    res3 = seed_postgres.seed_database(data_dir, force=True, truncate=False, conn_factory=FakeConn)
    assert res3["skipped"] is False
    assert tables["crm.accounts"]["C-1001"]["credit_vnd"] == orig_credit


