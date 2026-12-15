"""FastAPI application for agent-api (port 28101 -> 8000)."""

from __future__ import annotations

import hmac
import logging
import os
import uuid
from contextlib import asynccontextmanager
from typing import Any

import uvicorn
from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel, Field

from services.agent_api.agent_runtime import AgentRuntime
from services.shared.auth import (
    AuthError,
    ForbiddenError,
    TokenClaims,
    extract_bearer_token,
    issue_token,
    verify_token,
)

logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"))

_runtime: AgentRuntime | None = None


def get_runtime() -> AgentRuntime:
    if _runtime is None:
        raise RuntimeError("AgentRuntime is not initialized.")
    return _runtime


@asynccontextmanager
async def lifespan(_app: FastAPI):
    global _runtime
    _runtime = AgentRuntime()
    await _runtime.initialize()
    try:
        yield
    finally:
        if _runtime is not None:
            await _runtime.close()
            _runtime = None


app = FastAPI(title="vin-day28-agent-api", lifespan=lifespan)


class LoginRequest(BaseModel):
    username: str
    password: str


class ChatRequest(BaseModel):
    message: str = Field(..., min_length=1, max_length=4000)
    thread_id: str | None = None


class ResumeRequest(BaseModel):
    thread_id: str = Field(..., min_length=1)
    approve: bool


class ToolCallRequest(BaseModel):
    tool: str = Field(..., min_length=1)
    args: dict[str, Any] = Field(default_factory=dict)


def _user_credentials() -> dict[str, tuple[str, str]]:
    users: dict[str, tuple[str, str]] = {}
    analyst_pw = os.environ.get("ANALYST_PASSWORD", "")
    viewer_pw = os.environ.get("VIEWER_PASSWORD", "")
    admin_pw = os.environ.get("ADMIN_PASSWORD", "")
    if analyst_pw:
        users["analyst"] = (analyst_pw, "analyst")
    if viewer_pw:
        users["viewer"] = (viewer_pw, "viewer")
    if admin_pw:
        users["admin"] = (admin_pw, "admin")
    return users


def _authenticate(authorization: str | None) -> tuple[TokenClaims, str]:
    try:
        token = extract_bearer_token(authorization)
        claims = verify_token(token)
        return claims, token
    except AuthError as exc:
        raise HTTPException(status_code=401, detail=str(exc)) from exc
    except ForbiddenError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "service": "agent-api"}


@app.get("/metrics")
def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/auth/login")
def login(body: LoginRequest) -> dict[str, str]:
    users = _user_credentials()
    entry = users.get(body.username.strip())
    if entry is None:
        raise HTTPException(status_code=401, detail="Invalid username or password.")
    expected_pw, role = entry
    if not hmac.compare_digest(body.password.encode("utf-8"), expected_pw.encode("utf-8")):
        raise HTTPException(status_code=401, detail="Invalid username or password.")
    ttl = int(os.environ.get("JWT_TTL_SECONDS", "3600"))
    token = issue_token(sub=body.username.strip(), role=role, ttl_seconds=ttl)
    return {"access_token": token, "token_type": "bearer", "role": role}


@app.post("/chat")
async def chat(
    body: ChatRequest,
    authorization: str | None = Header(default=None),
) -> dict[str, Any]:
    claims, raw_jwt = _authenticate(authorization)
    thread_id = (body.thread_id or "").strip() or uuid.uuid4().hex[:12]
    return await get_runtime().invoke_chat(
        claims=claims,
        raw_jwt=raw_jwt,
        message=body.message,
        thread_id=thread_id,
    )


@app.post("/chat/resume")
async def chat_resume(
    body: ResumeRequest,
    authorization: str | None = Header(default=None),
) -> dict[str, Any]:
    claims, raw_jwt = _authenticate(authorization)
    if claims.role not in {"analyst", "admin"}:
        raise HTTPException(status_code=403, detail="Chỉ analyst hoặc admin được phép phê duyệt.")
    try:
        return await get_runtime().resume_chat(
            claims=claims,
            raw_jwt=raw_jwt,
            thread_id=body.thread_id.strip(),
            approve=body.approve,
        )
    except ForbiddenError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@app.get("/threads/{thread_id}")
async def get_thread(
    thread_id: str,
    authorization: str | None = Header(default=None),
) -> dict[str, Any]:
    claims, _ = _authenticate(authorization)
    try:
        return await get_runtime().get_thread_state(claims=claims, thread_id=thread_id)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@app.post("/tools/call")
async def tools_call(
    body: ToolCallRequest,
    authorization: str | None = Header(default=None),
) -> dict[str, Any]:
    claims, raw_jwt = _authenticate(authorization)
    try:
        return await get_runtime().call_tool_direct(
            claims=claims,
            raw_jwt=raw_jwt,
            tool_name=body.tool,
            args=body.args,
        )
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ForbiddenError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc


@app.get("/sandbox/probe")
async def sandbox_probe(authorization: str | None = Header(default=None)) -> dict[str, Any]:
    _authenticate(authorization)
    info = await get_runtime().clients.probe_sandbox()
    return {"kernel": info.get("kernel", "unknown"), "runtime": info.get("runtime", "runc")}


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8000")))
