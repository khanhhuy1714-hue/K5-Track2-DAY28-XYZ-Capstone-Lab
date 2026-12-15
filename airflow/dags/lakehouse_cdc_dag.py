"""Airflow DAG: CDC -> Bronze -> Silver -> Contract -> Gold -> Publish.

Runs every minute with max_active_runs=1.
No data flows through Airflow; each task is an idempotent HTTP call to the pipeline service.
HTTP 422 from contract_check raises AirflowFailException (no retry) so Gold is NOT published.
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


def _call_pipeline_step(step: str, airflow_run_id: str, timeout_s: int = 120) -> dict[str, Any]:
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
            # Fail immediately without retry so downstream Gold & Publish become upstream_failed
            raise AirflowFailException(f"Contract violation (HTTP 422) on step '{step}': {err_body}") from exc
        raise RuntimeError(f"Pipeline step '{step}' failed with HTTP {exc.code}: {err_body}") from exc


def _run_bronze(**context: Any) -> bool:
    result = _call_pipeline_step("bronze", context["run_id"])
    # Continue if new events arrived OR prior Bronze changes have not been published yet
    return bool(result.get("should_continue", result.get("changed", False) or result.get("pending_publish", False)))


def _run_step(step: str, **context: Any) -> dict[str, Any]:
    return _call_pipeline_step(step, context["run_id"])


default_args = {
    "owner": "phat-data-lakehouse",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(seconds=15),
}

with DAG(
    dag_id="lakehouse_cdc_pipeline",
    description="CDC Kafka -> Bronze -> Silver -> ODCS Contract -> Gold -> Publish",
    default_args=default_args,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="* * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["day28", "lakehouse", "cdc"],
) as dag:
    cdc_to_bronze = ShortCircuitOperator(
        task_id="cdc_to_bronze",
        python_callable=_run_bronze,
    )

    bronze_to_silver = PythonOperator(
        task_id="bronze_to_silver",
        python_callable=_run_step,
        op_kwargs={"step": "silver"},
    )

    contract_check = PythonOperator(
        task_id="contract_check",
        python_callable=_run_step,
        op_kwargs={"step": "contract"},
        retries=0,
    )

    silver_to_gold = PythonOperator(
        task_id="silver_to_gold",
        python_callable=_run_step,
        op_kwargs={"step": "gold"},
    )

    publish = PythonOperator(
        task_id="publish",
        python_callable=_run_step,
        op_kwargs={"step": "publish"},
    )

    cdc_to_bronze >> bronze_to_silver >> contract_check >> silver_to_gold >> publish
