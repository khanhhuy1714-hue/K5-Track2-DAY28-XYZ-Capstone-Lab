"""FastMCP server exposing Qdrant policy document search & retrieval tools."""

from __future__ import annotations

import logging
import os
from typing import Any

import uvicorn
from mcp.server.fastmcp import Context, FastMCP
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

from services.mcp_knowledge.handlers import McpKnowledgeHandlers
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
    "mcp-knowledge",
    host="0.0.0.0",
    stateless_http=True,
    json_response=True,
    transport_security=build_transport_security("mcp-knowledge"),
)
handlers = McpKnowledgeHandlers()


@mcp.custom_route("/health", methods=["GET"])
async def health(_request: Request) -> JSONResponse:
    return JSONResponse({"status": "ok", "service": "mcp-knowledge"})


@mcp.custom_route("/metrics", methods=["GET"])
async def metrics(_request: Request) -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@mcp.tool()
def search_documents(
    query: str,
    top_k: int = 4,
    category: str | None = None,
    ctx: Context | None = None,
) -> dict[str, Any]:
    """Tìm kiếm ngữ nghĩa các tài liệu chính sách nội bộ trên Qdrant (tự động lọc theo vai trò người gọi).
    Tham số: query (câu hỏi tiếng Việt), top_k (1..20), category (credit|order|data|ops|privacy|agent|vendor).
    Quyền: viewer, analyst, admin, research.
    """
    claims = safe_authenticate_ctx(ctx, "search_documents", denied_counter=TOOL_DENIED)
    try:
        res = handlers.search_documents(claims, query=query, top_k=top_k, category=category)
        MCP_CALLS.labels(server="mcp-knowledge", tool="search_documents", outcome="ok").inc()
        return res
    except Exception:
        MCP_CALLS.labels(server="mcp-knowledge", tool="search_documents", outcome="error").inc()
        raise


@mcp.tool()
def get_document(doc_id: str, ctx: Context | None = None) -> dict[str, Any]:
    """Đọc toàn văn một tài liệu chính sách theo mã `doc_id` (tôn trọng lọc `min_role` trong Qdrant).
    Tham số: doc_id (ví dụ DOC-CREDIT-01).
    Quyền: viewer, analyst, admin, research.
    """
    claims = safe_authenticate_ctx(ctx, "get_document", denied_counter=TOOL_DENIED)
    try:
        res = handlers.get_document(claims, doc_id=doc_id)
        MCP_CALLS.labels(server="mcp-knowledge", tool="get_document", outcome="ok").inc()
        return res
    except Exception:
        MCP_CALLS.labels(server="mcp-knowledge", tool="get_document", outcome="error").inc()
        raise


app = AuthHeaderMiddleware(mcp.streamable_http_app())

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8000")))
