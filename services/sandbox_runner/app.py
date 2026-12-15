"""FastAPI service for sandbox-runner (internal only, bearer SANDBOX_TOKEN)."""

from __future__ import annotations

import logging
import os

import uvicorn
from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from pydantic import BaseModel, Field

from services.sandbox_runner.runner import MAX_CODE_CHARS, SandboxRunner
from services.shared.auth import AuthError, verify_service_token
from services.shared.validators import ValidationError

logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"))

SANDBOX_RUNS = Counter(
    "day28_sandbox_runs_total",
    "Total sandbox executions by outcome",
    ["outcome"],
)

app = FastAPI(title="vin-day28-sandbox-runner")
runner = SandboxRunner()


class RunRequest(BaseModel):
    code: str = Field(..., min_length=1, max_length=MAX_CODE_CHARS)


def _require_sandbox_auth(authorization: str | None) -> None:
    expected = os.environ.get("SANDBOX_TOKEN", "")
    try:
        verify_service_token(authorization, expected)
    except AuthError as exc:
        raise HTTPException(status_code=401, detail=str(exc)) from exc


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "service": "sandbox-runner"}


@app.get("/metrics")
def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/probe")
def probe(authorization: str | None = Header(default=None)) -> dict[str, str]:
    _require_sandbox_auth(authorization)
    return runner.probe()


@app.post("/run")
def run_code(
    body: RunRequest,
    authorization: str | None = Header(default=None),
) -> dict[str, object]:
    _require_sandbox_auth(authorization)
    try:
        result = runner.run(body.code)
    except ValidationError as exc:
        SANDBOX_RUNS.labels(outcome="error").inc()
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        SANDBOX_RUNS.labels(outcome="error").inc()
        raise HTTPException(status_code=500, detail=f"Sandbox failure: {exc}") from exc

    if result["timed_out"]:
        SANDBOX_RUNS.labels(outcome="timeout").inc()
    elif result["exit_code"] == 0:
        SANDBOX_RUNS.labels(outcome="ok").inc()
    else:
        SANDBOX_RUNS.labels(outcome="error").inc()
    return result


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8000")))
