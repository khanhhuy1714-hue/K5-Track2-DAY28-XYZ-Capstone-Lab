"""FastAPI HTTP service for the Capstone Day 28 Data Lakehouse Pipeline (port 28116)."""

from __future__ import annotations

import hmac
from typing import Any

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel, Field

from app.config import Settings
from app.metrics import PIPELINE_STEPS_TOTAL
from app.pipeline_engine import ContractViolationError, PipelineEngine


class StepRequest(BaseModel):
    airflow_run_id: str = Field(default="manual", min_length=1, max_length=200)


def create_app(engine: PipelineEngine | None = None, settings: Settings | None = None) -> FastAPI:
    cfg = settings or (engine.settings if engine is not None else Settings.from_env())
    eng = engine or PipelineEngine(cfg)

    app = FastAPI(title="Vin Day28 Lakehouse Pipeline", version="1.0.0")

    def verify_token(authorization: str | None = Header(default=None)) -> None:
        if not cfg.pipeline_token:
            return
        if not authorization or not authorization.startswith("Bearer "):
            raise HTTPException(status_code=401, detail="Missing bearer token")
        token = authorization.removeprefix("Bearer ").strip()
        if not hmac.compare_digest(token, cfg.pipeline_token):
            raise HTTPException(status_code=401, detail="Invalid bearer token")

    step_handlers = {
        "bronze": eng.step_bronze,
        "silver": eng.step_silver,
        "contract": eng.step_contract,
        "gold": eng.step_gold,
        "publish": eng.step_publish,
        "docs_bronze": eng.step_docs_bronze,
        "docs_silver": eng.step_docs_silver,
        "docs_contract": eng.step_docs_contract,
        "docs_embed": eng.step_docs_embed,
    }

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/metrics")
    def metrics() -> Response:
        return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)

    @app.post("/steps/{step_name}", dependencies=[Depends(verify_token)])
    def run_step(step_name: str, req: StepRequest) -> dict[str, Any]:
        handler = step_handlers.get(step_name)
        if handler is None:
            raise HTTPException(status_code=404, detail=f"Unknown pipeline step: {step_name}")
        try:
            result = handler(req.airflow_run_id)
            PIPELINE_STEPS_TOTAL.labels(step=step_name, outcome="ok").inc()
            return result
        except ContractViolationError as exc:
            PIPELINE_STEPS_TOTAL.labels(step=step_name, outcome="failed").inc()
            raise HTTPException(
                status_code=422,
                detail={
                    "message": exc.message,
                    "failed": exc.failed,
                    "report_path": exc.report_path,
                    "quarantine_path": exc.quarantine_path,
                },
            )
        except Exception as exc:
            PIPELINE_STEPS_TOTAL.labels(step=step_name, outcome="error").inc()
            raise HTTPException(status_code=500, detail=str(exc))

    @app.get("/publication", dependencies=[Depends(verify_token)])
    def publication() -> dict[str, Any]:
        pub = eng.get_publication()
        if pub is None:
            raise HTTPException(status_code=404, detail="No Gold publication yet")
        return pub

    @app.get("/facts/{account_id}", dependencies=[Depends(verify_token)])
    def facts(account_id: str) -> dict[str, Any]:
        fact = eng.get_account_fact(account_id)
        if fact is None:
            raise HTTPException(status_code=404, detail=f"Account {account_id} not found in published Gold")
        return fact

    @app.get("/gold/region_summary", dependencies=[Depends(verify_token)])
    def region_summary() -> dict[str, Any]:
        summary = eng.get_region_summary()
        if summary is None:
            raise HTTPException(status_code=404, detail="No Gold publication yet")
        return summary

    @app.get("/tables", dependencies=[Depends(verify_token)])
    def tables() -> dict[str, Any]:
        return eng.get_tables_status()

    @app.get("/lineage/events", dependencies=[Depends(verify_token)])
    def lineage_events(limit: int = Query(default=20, ge=1, le=200)) -> dict[str, Any]:
        events = eng.lineage.list_events(limit=limit)
        return {"count": len(events), "events": events}

    return app


app = create_app()
