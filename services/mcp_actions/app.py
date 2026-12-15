"""FastMCP server exposing idempotent ERP credit request write tool."""

from __future__ import annotations

import logging
import os
from typing import Any

import uvicorn
from mcp.server.fastmcp import Context, FastMCP
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

from services.mcp_actions.handlers import McpActionsHandlers
from services.shared.mcp_helpers import (
    AuthHeaderMiddleware,
    build_transport_security,
    safe_authenticate_ctx,
)

logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"))

MCP_CALLS = Counter(
    "day28_mcp_tool_calls_total",
    "Total MCP tool calls",
    ["server", "tool", "outcome"],
)
TOOL_DENIED = Counter(
    "day28_agent_tool_denied_total",
    "Total denied tool calls by role",
    ["tool", "role"],
)

mcp = FastMCP(
    "mcp-actions",
    host="0.0.0.0",
    stateless_http=True,
    json_response=True,
    transport_security=build_transport_security("mcp-actions"),
)
handlers = McpActionsHandlers()


@mcp.custom_route("/health", methods=["GET"])
async def health(_request: Request) -> JSONResponse:
    return JSONResponse({"status": "ok", "service": "mcp-actions"})


@mcp.custom_route("/metrics", methods=["GET"])
async def metrics(_request: Request) -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@mcp.tool()
def create_credit_request(
    account_id: str,
    requested_vnd: int,
    reason: str,
    idempotency_key: str,
    ctx: Context | None = None,
) -> dict[str, Any]:
    """Tạo yêu cầu nâng hạn mức tín dụng trong ERP (`erp.credit_requests`) một cách idempotent.
    Tham số: account_id (C-xxxx), requested_vnd (1..5_000_000_000), reason, idempotency_key (8..80 ký tự).
    Quyền: CHỈ analyst và admin (viewer bị từ chối). Chỉ gọi sau khi người có quyền đã duyệt.
    """
    claims = safe_authenticate_ctx(ctx, "create_credit_request", denied_counter=TOOL_DENIED)
    try:
        res = handlers.create_credit_request(
            claims,
            account_id=account_id,
            requested_vnd=requested_vnd,
            reason=reason,
            idempotency_key=idempotency_key,
        )
        MCP_CALLS.labels(server="mcp-actions", tool="create_credit_request", outcome="ok").inc()
        return res
    except Exception:
        MCP_CALLS.labels(server="mcp-actions", tool="create_credit_request", outcome="error").inc()
        raise


app = AuthHeaderMiddleware(mcp.streamable_http_app())

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8000")))
