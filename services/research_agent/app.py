"""FastAPI A2A server for research-agent."""

from __future__ import annotations

import logging
import os
from typing import Any

import uvicorn
from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest

from services.research_agent.executor import ResearchExecutor
from services.shared.auth import AuthError, verify_service_token

logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"))

A2A_TASKS = Counter(
    "day28_a2a_tasks_total",
    "Total A2A research tasks by outcome",
    ["outcome"],
)

app = FastAPI(title="vin-day28-research-agent")
executor = ResearchExecutor()


def _extract_question_from_params(params: dict[str, Any]) -> str:
    msg = params.get("message") or {}
    parts = msg.get("parts") or []
    texts: list[str] = []
    for p in parts:
        if isinstance(p, dict) and isinstance(p.get("text"), str):
            texts.append(p["text"])
    if texts:
        return "\n".join(texts).strip()
    if isinstance(params.get("question"), str):
        return params["question"].strip()
    return ""


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "service": "research-agent"}


@app.get("/metrics")
def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/.well-known/agent-card.json")
def agent_card() -> dict[str, Any]:
    """Public A2A Agent Card describing policy-research capability."""
    public_url = os.environ.get("A2A_PUBLIC_URL", "http://research-agent:8000")
    return {
        "name": "vin-day28-research-agent",
        "description": "Trợ lý A2A chuyên tra cứu và tổng hợp tài liệu chính sách nội bộ có trích dẫn [DOC-...].",
        "url": public_url,
        "version": "1.0.0",
        "capabilities": {"streaming": False, "pushNotifications": False},
        "defaultInputModes": ["text"],
        "defaultOutputModes": ["text"],
        "skills": [
            {
                "id": "policy-research",
                "name": "Nghiên cứu chính sách nội bộ",
                "description": "Tìm tài liệu trong Qdrant theo vai trò research và tóm tắt bằng tiếng Việt kèm nguồn [DOC-...].",
                "tags": ["policy", "rag", "vietnamese"],
            }
        ],
    }


@app.post("/")
async def jsonrpc_entrypoint(
    request: Request,
    authorization: str | None = Header(default=None),
) -> JSONResponse:
    expected = os.environ.get("A2A_TOKEN", "")
    try:
        verify_service_token(authorization, expected)
    except AuthError as exc:
        raise HTTPException(status_code=401, detail=str(exc)) from exc

    try:
        body = await request.json()
    except Exception as exc:
        return JSONResponse(
            {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": f"Invalid JSON: {exc}"}},
            status_code=400,
        )

    rpc_id = body.get("id")
    method = body.get("method", "")
    params = body.get("params") or {}

    if method in {"message/send", "tasks/send"}:
        question = _extract_question_from_params(params)
        task_id = params.get("id") or (params.get("message") or {}).get("taskId")
        context_id = params.get("contextId") or (params.get("message") or {}).get("contextId")
        record = await executor.execute(question=question, task_id=task_id, context_id=context_id)
        A2A_TASKS.labels(outcome="ok" if record.state == "completed" else "error").inc()
        return JSONResponse({"jsonrpc": "2.0", "id": rpc_id, "result": record.to_a2a_dict()})

    if method == "tasks/get":
        tid = str(params.get("id") or "")
        record = executor.tasks.get(tid)
        if record is None:
            return JSONResponse(
                {"jsonrpc": "2.0", "id": rpc_id, "error": {"code": -32001, "message": f"Task {tid} not found"}},
                status_code=404,
            )
        return JSONResponse({"jsonrpc": "2.0", "id": rpc_id, "result": record.to_a2a_dict()})

    return JSONResponse(
        {"jsonrpc": "2.0", "id": rpc_id, "error": {"code": -32601, "message": f"Method not found: {method}"}},
        status_code=404,
    )


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8000")))
