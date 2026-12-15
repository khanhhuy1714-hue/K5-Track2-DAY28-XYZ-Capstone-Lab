"""Shared MCP Streamable HTTP middleware and authentication helpers."""

from __future__ import annotations

from contextvars import ContextVar
import os
from typing import Any

from services.shared.auth import (
    AuthError,
    ForbiddenError,
    TokenClaims,
    extract_bearer_token,
    require_tool_role,
    verify_token,
)

current_auth_header: ContextVar[str | None] = ContextVar("current_auth_header", default=None)


def build_transport_security(service_name: str) -> Any:
    """Build TransportSecuritySettings allowing Docker Compose & loopback hostnames."""
    from mcp.server.transport_security import TransportSecuritySettings  # type: ignore[import-not-found]

    allowed = [
        service_name,
        f"{service_name}:*",
        "127.0.0.1",
        "127.0.0.1:*",
        "localhost",
        "localhost:*",
        "[::1]",
        "[::1]:*",
    ]
    extra = os.environ.get("MCP_ALLOWED_HOSTS", "")
    for item in extra.split(","):
        cleaned = item.strip()
        if cleaned and cleaned not in allowed:
            allowed.append(cleaned)
    return TransportSecuritySettings(
        enable_dns_rebinding_protection=True,
        allowed_hosts=allowed,
    )


class AuthHeaderMiddleware:
    """ASGI middleware capturing the incoming Authorization header into ContextVar."""

    def __init__(self, app: Any) -> None:
        self.app = app

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope.get("type") == "http":
            auth_val: str | None = None
            for key, value in scope.get("headers") or ():
                if key.lower() == b"authorization":
                    auth_val = value.decode("latin-1")
                    break
            token = current_auth_header.set(auth_val)
            try:
                await self.app(scope, receive, send)
            finally:
                current_auth_header.reset(token)
            return
        await self.app(scope, receive, send)


def extract_auth_from_mcp_context(ctx: Any) -> str | None:
    """Read Authorization header from MCP request context or ASGI ContextVar fallback."""
    if ctx is not None:
        try:
            req_ctx = getattr(ctx, "request_context", None)
            request = getattr(req_ctx, "request", None) if req_ctx is not None else None
            headers = getattr(request, "headers", None) if request is not None else None
            if headers is not None:
                auth = headers.get("authorization") or headers.get("Authorization")
                if auth:
                    return str(auth)
        except Exception:
            pass
    return current_auth_header.get()


def authenticate_mcp_call(
    authorization: str | None,
    tool_name: str,
    denied_counter: Any | None = None,
) -> TokenClaims:
    """Verify JWT and tool RBAC for an MCP tool call, incrementing denied metrics."""
    token = extract_bearer_token(authorization)
    claims = verify_token(token)
    try:
        require_tool_role(claims.role, tool_name)
    except ForbiddenError:
        if denied_counter is not None:
            denied_counter.labels(tool=tool_name, role=claims.role).inc()
        raise
    return claims


def safe_authenticate_ctx(
    ctx: Any,
    tool_name: str,
    denied_counter: Any | None = None,
) -> TokenClaims:
    """Authenticate an MCP call from FastMCP Context."""
    auth_header = extract_auth_from_mcp_context(ctx)
    try:
        return authenticate_mcp_call(auth_header, tool_name, denied_counter=denied_counter)
    except AuthError as exc:
        if denied_counter is not None:
            denied_counter.labels(tool=tool_name, role="anonymous").inc()
        raise PermissionError(f"401 Unauthorized: {exc}") from exc
    except ForbiddenError as exc:
        raise PermissionError(f"403 Forbidden: {exc}") from exc
