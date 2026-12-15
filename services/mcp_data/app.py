"""FastMCP server exposing read-only CRM, ERP, Gold, and Lineage tools."""

from __future__ import annotations

import logging
import os
from typing import Any

import uvicorn
from mcp.server.fastmcp import Context, FastMCP
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

from services.mcp_data.handlers import McpDataHandlers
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
    "mcp-data",
    host="0.0.0.0",
    stateless_http=True,
    json_response=True,
    transport_security=build_transport_security("mcp-data"),
)
handlers = McpDataHandlers()


@mcp.custom_route("/health", methods=["GET"])
async def health(_request: Request) -> JSONResponse:
    return JSONResponse({"status": "ok", "service": "mcp-data"})


@mcp.custom_route("/metrics", methods=["GET"])
async def metrics(_request: Request) -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@mcp.tool()
def describe_dataset(name: str | None = None, ctx: Context | None = None) -> dict[str, Any]:
    """Mô tả cấu trúc và ràng buộc của các bảng dữ liệu CRM, ERP, Gold và tài liệu (docs).
    Tham số: name (tùy chọn: crm.accounts, erp.orders, erp.credit_requests, gold.account_facts, gold.region_summary, docs).
    Quyền: viewer, analyst, admin, research.
    """
    claims = safe_authenticate_ctx(ctx, "describe_dataset", denied_counter=TOOL_DENIED)
    try:
        res = handlers.describe_dataset(claims, name=name)
        MCP_CALLS.labels(server="mcp-data", tool="describe_dataset", outcome="ok").inc()
        return res
    except Exception:
        MCP_CALLS.labels(server="mcp-data", tool="describe_dataset", outcome="error").inc()
        raise


@mcp.tool()
def read_crm(
    account_id: str | None = None,
    region: str | None = None,
    segment: str | None = None,
    limit: int = 20,
    ctx: Context | None = None,
) -> dict[str, Any]:
    """Đọc thông tin khách hàng từ CRM (`crm.accounts`): tên, vùng, phân khúc, trạng thái, hạn mức tín dụng (VND).
    Tham số: account_id (C-xxxx), region, segment (sme|mid|enterprise), limit (1..200).
    Quyền: viewer, analyst, admin.
    """
    claims = safe_authenticate_ctx(ctx, "read_crm", denied_counter=TOOL_DENIED)
    try:
        res = handlers.read_crm(
            claims,
            account_id=account_id,
            region=region,
            segment=segment,
            limit=limit,
        )
        MCP_CALLS.labels(server="mcp-data", tool="read_crm", outcome="ok").inc()
        return res
    except Exception:
        MCP_CALLS.labels(server="mcp-data", tool="read_crm", outcome="error").inc()
        raise


@mcp.tool()
def read_erp(
    account_id: str | None = None,
    kind: str = "orders",
    status: str | None = None,
    limit: int = 20,
    ctx: Context | None = None,
) -> dict[str, Any]:
    """Đọc dữ liệu ERP (`erp.orders` hoặc `erp.credit_requests`) theo khách hàng và trạng thái.
    Tham số: account_id (C-xxxx), kind ('orders'|'credit_requests'), status, limit (1..200).
    Quyền: CHỈ analyst và admin (viewer bị từ chối).
    """
    claims = safe_authenticate_ctx(ctx, "read_erp", denied_counter=TOOL_DENIED)
    try:
        res = handlers.read_erp(
            claims,
            account_id=account_id,
            kind=kind,
            status=status,
            limit=limit,
        )
        MCP_CALLS.labels(server="mcp-data", tool="read_erp", outcome="ok").inc()
        return res
    except Exception:
        MCP_CALLS.labels(server="mcp-data", tool="read_erp", outcome="error").inc()
        raise


@mcp.tool()
def query_gold(
    view: str = "account_facts",
    account_id: str | None = None,
    ctx: Context | None = None,
) -> dict[str, Any]:
    """Truy vấn số liệu tổng hợp đã công bố từ tầng Gold Lakehouse (kèm `gold_version`).
    Tham số: view ('account_facts'|'region_summary'), account_id (C-xxxx, dùng cho account_facts).
    Quyền: viewer, analyst, admin.
    """
    claims = safe_authenticate_ctx(ctx, "query_gold", denied_counter=TOOL_DENIED)
    try:
        res = handlers.query_gold(claims, view=view, account_id=account_id)
        MCP_CALLS.labels(server="mcp-data", tool="query_gold", outcome="ok").inc()
        return res
    except Exception:
        MCP_CALLS.labels(server="mcp-data", tool="query_gold", outcome="error").inc()
        raise


@mcp.tool()
def get_lineage(limit: int = 10, ctx: Context | None = None) -> dict[str, Any]:
    """Lấy lịch sử OpenLineage và phiên bản Gold đang công bố từ pipeline.
    Tham số: limit (1..100).
    Quyền: viewer, analyst, admin.
    """
    claims = safe_authenticate_ctx(ctx, "get_lineage", denied_counter=TOOL_DENIED)
    try:
        res = handlers.get_lineage(claims, limit=limit)
        MCP_CALLS.labels(server="mcp-data", tool="get_lineage", outcome="ok").inc()
        return res
    except Exception:
        MCP_CALLS.labels(server="mcp-data", tool="get_lineage", outcome="error").inc()
        raise


app = AuthHeaderMiddleware(mcp.streamable_http_app())

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8000")))
