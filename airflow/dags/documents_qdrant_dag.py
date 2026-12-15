"""Airflow DAG: Policy Documents JSON -> Bronze -> Silver -> Contract -> Qdrant Embed.

Runs every 10 minutes with max_active_runs=1.
Embeddings are generated via LiteLLM alias `embed` (vllm-embedding, 384 dims) and
upserted to Qdrant collection `docs` with role-filter payload indexes.
"""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from typing import Any

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator, ShortCircuitOperator

PIPELINE_URL = os.getenv("PIPELINE_URL", "http://pipeline:8000").rstrip("/")
PIPELINE_TOKEN = os.getenv("PIPELINE_TOKEN", "")


def _call_pipeline_step(step: str, airflow_run_id: str, timeout_s: int = 180) -> dict[str, Any]:
    url = f"{PIPELINE_URL}/steps/{step}"
    body = json.dumps({"airflow_run_id": airflow_run_id}).encode("utf-8")
    headers = {"Content-Type": "application/json"}
    if PIPELINE_TOKEN:
        headers["Authorization"] = f"Bearer {PIPELINE_TOKEN}"

    req = urllib.request.Request(url=url, data=body, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        err_body = exc.read().decode("utf-8", errors="replace")
        if exc.code == 422:
            raise AirflowFailException(f"Document contract violation (HTTP 422) on '{step}': {err_body}") from exc
        raise RuntimeError(f"Pipeline step '{step}' failed with HTTP {exc.code}: {err_body}") from exc


def _run_docs_bronze(**context: Any) -> bool:
    result = _call_pipeline_step("docs_bronze", context["run_id"])
    # Continue if documents changed OR prior bronze revisions have not been indexed to Qdrant yet
    return bool(result.get("should_continue", result.get("changed", False) or result.get("pending_publish", False)))


def _run_step(step: str, **context: Any) -> dict[str, Any]:
    return _call_pipeline_step(step, context["run_id"])


default_args = {
    "owner": "phat-data-lakehouse",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(seconds=20),
}

with DAG(
    dag_id="documents_qdrant_pipeline",
    description="Policy Documents JSON -> Bronze -> Silver -> Contract -> Qdrant",
    default_args=default_args,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="*/10 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["day28", "documents", "qdrant"],
) as dag:
    docs_bronze = ShortCircuitOperator(
        task_id="docs_bronze",
        python_callable=_run_docs_bronze,
    )

    docs_silver = PythonOperator(
        task_id="docs_silver",
        python_callable=_run_step,
        op_kwargs={"step": "docs_silver"},
    )

    docs_contract = PythonOperator(
        task_id="docs_contract",
        python_callable=_run_step,
        op_kwargs={"step": "docs_contract"},
        retries=0,
    )

    docs_embed = PythonOperator(
        task_id="docs_embed",
        python_callable=_run_step,
        op_kwargs={"step": "docs_embed"},
    )

    docs_bronze >> docs_silver >> docs_contract >> docs_embed
