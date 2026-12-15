"""Prometheus metrics for the lakehouse pipeline service.

Metric names strictly match docs/API-SPEC.md and pseudocode/06-observability.md.
"""

from __future__ import annotations

from prometheus_client import Counter, Gauge

PIPELINE_STEPS_TOTAL = Counter(
    "day28_pipeline_steps_total",
    "Total pipeline step executions by step and outcome",
    labelnames=("step", "outcome"),
)

PIPELINE_GOLD_VERSION = Gauge(
    "day28_pipeline_gold_version",
    "Latest published Delta version of gold/account_facts",
)

PIPELINE_PUBLISHED_SECONDS = Gauge(
    "day28_pipeline_published_seconds",
    "Unix timestamp (seconds) of the last successful Gold publication",
)

PIPELINE_CDC_DELAY_SECONDS = Gauge(
    "day28_pipeline_cdc_delay_seconds",
    "Observed CDC end-to-end delay in seconds at publication time",
)

PIPELINE_CONTRACT_FAILURES_TOTAL = Counter(
    "day28_pipeline_contract_failures_total",
    "Total data contract and envelope validation failures",
    labelnames=("dataset", "check"),
)
