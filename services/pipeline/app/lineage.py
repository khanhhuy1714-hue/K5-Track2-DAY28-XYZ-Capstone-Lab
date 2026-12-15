"""OpenLineage RunEvent emitter storing events under lake/lineage/YYYYMMDD/*.json."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any

from app.storage import LakeStorage

OL_SCHEMA_URL = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent"
OL_PRODUCER = "https://vin-day28.local/pipeline/1.0"
JOB_NAMESPACE = "vin-day28"


class LineageEmitter:
    def __init__(self, storage: LakeStorage) -> None:
        self.storage = storage

    def emit(
        self,
        *,
        step: str,
        event_type: str,
        run_id: str,
        inputs: list[str] | None = None,
        outputs: list[dict[str, Any]] | None = None,
        extra_facets: dict[str, Any] | None = None,
    ) -> str:
        now = datetime.now(timezone.utc)
        ol_run_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"vin-day28:{step}:{run_id}"))

        run_facets: dict[str, Any] = {
            "airflowRun": {
                "_producer": OL_PRODUCER,
                "_schemaURL": "https://vin-day28.local/facets/AirflowRunFacet.json",
                "airflowRunId": run_id,
            }
        }
        if extra_facets:
            run_facets.update(extra_facets)

        input_datasets = [
            {"namespace": JOB_NAMESPACE, "name": name, "facets": {}}
            for name in (inputs or [])
        ]

        output_datasets = []
        for out in (outputs or []):
            facets: dict[str, Any] = {}
            if "rowCount" in out and out["rowCount"] is not None:
                facets["outputStatistics"] = {
                    "_producer": OL_PRODUCER,
                    "_schemaURL": "https://openlineage.io/spec/facets/1-0-2/OutputStatisticsOutputDatasetFacet.json",
                    "rowCount": int(out["rowCount"]),
                }
            if "version" in out and out["version"] is not None:
                facets["version"] = {
                    "_producer": OL_PRODUCER,
                    "_schemaURL": "https://openlineage.io/spec/facets/1-0-1/DatasetVersionDatasetFacet.json",
                    "datasetVersion": str(out["version"]),
                }
            output_datasets.append(
                {
                    "namespace": JOB_NAMESPACE,
                    "name": out["name"],
                    "facets": facets,
                }
            )

        event = {
            "eventType": event_type,
            "eventTime": now.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
            "airflow_run_id": run_id,
            "step": step,
            "producer": OL_PRODUCER,
            "schemaURL": OL_SCHEMA_URL,
            "run": {
                "runId": ol_run_id,
                "facets": run_facets,
            },
            "job": {
                "namespace": JOB_NAMESPACE,
                "name": f"pipeline.{step}",
                "facets": {},
            },
            "inputs": input_datasets,
            "outputs": output_datasets,
        }

        day_dir = now.strftime("%Y%m%d")
        ts_slug = now.strftime("%H%M%S_%f")
        safe_run = "".join(ch if ch.isalnum() or ch in ("-", "_") else "_" for ch in run_id)[:48]
        rel_path = f"lineage/{day_dir}/{ts_slug}_{step}_{safe_run}_{event_type}.json"
        return self.storage.put_json(rel_path, event)

    def list_events(self, limit: int = 20) -> list[dict[str, Any]]:
        return self.storage.list_json("lineage", limit=limit)
