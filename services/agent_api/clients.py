"""Upstream clients for LiteLLM /mcp gateway, direct MCP fallback, sandbox-runner, and A2A research-agent."""

from __future__ import annotations

import json
import os
import time
from typing import Any

import httpx

from services.shared.auth import normalize_tool_name, read_secret_or_file

MCP_SERVER_BY_TOOL: dict[str, str] = {
    "describe_dataset": "mcp-data",
    "read_crm": "mcp-data",
    "read_erp": "mcp-data",
    "query_gold": "mcp-data",
    "get_lineage": "mcp-data",
    "search_documents": "mcp-knowledge",
    "get_document": "mcp-knowledge",
    "create_credit_request": "mcp-actions",
}


class ServiceClients:
    """Client facade used by agent-api tools and /tools/call."""

    def __init__(self) -> None:
        self.litellm_url = os.environ.get("LITELLM_URL", "http://litellm:4000").rstrip("/")
        self.litellm_mcp_url = os.environ.get("LITELLM_MCP_URL", f"{self.litellm_url}/mcp")
        self.use_direct_mcp = os.environ.get("USE_DIRECT_MCP", "").lower() in {"1", "true"}
        self.mcp_urls = {
            "mcp-data": os.environ.get("MCP_DATA_URL", "http://mcp-data:8000/mcp"),
            "mcp-knowledge": os.environ.get("MCP_KNOWLEDGE_URL", "http://mcp-knowledge:8000/mcp"),
            "mcp-actions": os.environ.get("MCP_ACTIONS_URL", "http://mcp-actions:8000/mcp"),
        }
        self.sandbox_url = os.environ.get("SANDBOX_URL", "http://sandbox-runner:8000").rstrip("/")
        self.sandbox_token = os.environ.get("SANDBOX_TOKEN", "")
        self.research_url = (
            os.environ.get("RESEARCH_AGENT_URL")
            or os.environ.get("A2A_URL")
            or "http://research-agent:8000"
        ).rstrip("/")
        self.a2a_token = os.environ.get("A2A_TOKEN", "")

        # Cache of gateway MCP tool names per role (TTL ~5 min per pseudocode/03-auth-mcp.md)
        self._tool_cache: dict[str, tuple[float, dict[str, str]]] = {}
        self._cache_ttl = float(os.environ.get("MCP_TOOL_CACHE_TTL", "300"))

    def get_litellm_key(self) -> str:
        return read_secret_or_file(
            "AGENT_KEY_FILE",
            "AGENT_LITELLM_KEY",
            "LITELLM_API_KEY",
            "LITELLM_MASTER_KEY",
        )

    def _gateway_headers(self, user_jwt: str, traceparent: str | None = None) -> dict[str, str]:
        headers = {
            "Authorization": f"Bearer {self.get_litellm_key()}",
            "x-mcp-data-authorization": f"Bearer {user_jwt}",
            "x-mcp-knowledge-authorization": f"Bearer {user_jwt}",
            "x-mcp-actions-authorization": f"Bearer {user_jwt}",
            "x-mcp-mcp-data-authorization": f"Bearer {user_jwt}",
            "x-mcp-mcp-knowledge-authorization": f"Bearer {user_jwt}",
            "x-mcp-mcp-actions-authorization": f"Bearer {user_jwt}",
        }
        if traceparent:
            headers["traceparent"] = traceparent
        return headers

    async def _discover_gateway_tools(
        self,
        role: str,
        user_jwt: str,
        traceparent: str | None = None,
    ) -> dict[str, str]:
        now = time.monotonic()
        cached = self._tool_cache.get(role)
        if cached and now - cached[0] < self._cache_ttl:
            return cached[1]

        from mcp import ClientSession  # type: ignore[import-not-found]
        from mcp.client.streamable_http import streamablehttp_client  # type: ignore[import-not-found]

        mapping: dict[str, str] = {}
        headers = self._gateway_headers(user_jwt, traceparent=traceparent)
        async with streamablehttp_client(self.litellm_mcp_url, headers=headers) as (read, write, _):
            async with ClientSession(read, write) as session:
                await session.initialize()
                listed = await session.list_tools()
                for tool in listed.tools:
                    short = normalize_tool_name(tool.name)
                    mapping[short] = tool.name
        self._tool_cache[role] = (now, mapping)
        return mapping

    async def call_mcp(
        self,
        tool_name: str,
        args: dict[str, Any],
        user_jwt: str,
        role: str,
        traceparent: str | None = None,
    ) -> Any:
        """Invoke an MCP tool via LiteLLM /mcp gateway (with direct MCP fallback)."""
        from mcp import ClientSession  # type: ignore[import-not-found]
        from mcp.client.streamable_http import streamablehttp_client  # type: ignore[import-not-found]

        short_name = normalize_tool_name(tool_name)
        result = None

        if not self.use_direct_mcp:
            try:
                mapping = await self._discover_gateway_tools(role, user_jwt, traceparent=traceparent)
                gateway_name = mapping.get(short_name, short_name)
                headers = self._gateway_headers(user_jwt, traceparent=traceparent)
                async with streamablehttp_client(self.litellm_mcp_url, headers=headers) as (read, write, _):
                    async with ClientSession(read, write) as session:
                        await session.initialize()
                        result = await session.call_tool(gateway_name, args)
            except Exception:
                result = None

        if result is None:
            server = MCP_SERVER_BY_TOOL.get(short_name)
            if not server:
                raise KeyError(f"Unknown MCP tool: {tool_name}")
            direct_url = self.mcp_urls[server]
            headers = {"Authorization": f"Bearer {user_jwt}"}
            if traceparent:
                headers["traceparent"] = traceparent
            async with streamablehttp_client(direct_url, headers=headers) as (read, write, _):
                async with ClientSession(read, write) as session:
                    await session.initialize()
                    result = await session.call_tool(short_name, args)

        return self._parse_mcp_result(result)

    @staticmethod
    def _parse_mcp_result(result: Any) -> Any:
        if getattr(result, "isError", False):
            texts = [getattr(c, "text", str(c)) for c in (getattr(result, "content", None) or [])]
            raise RuntimeError("; ".join(texts) or "MCP tool returned error.")
        structured = getattr(result, "structuredContent", None)
        if structured is not None:
            if isinstance(structured, dict) and set(structured.keys()) == {"result"}:
                return structured["result"]
            return structured
        texts = [getattr(c, "text", "") for c in (getattr(result, "content", None) or []) if getattr(c, "text", None)]
        joined = "\n".join(texts).strip()
        if not joined:
            return {}
        try:
            return json.loads(joined)
        except json.JSONDecodeError:
            return {"text": joined}

    async def probe_sandbox(self) -> dict[str, Any]:
        headers = {"Authorization": f"Bearer {self.sandbox_token}"}
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.get(f"{self.sandbox_url}/probe", headers=headers)
            resp.raise_for_status()
            return resp.json()

    async def run_sandbox(self, code: str) -> dict[str, Any]:
        headers = {
            "Authorization": f"Bearer {self.sandbox_token}",
            "Content-Type": "application/json",
        }
        async with httpx.AsyncClient(timeout=20.0) as client:
            resp = await client.post(
                f"{self.sandbox_url}/run",
                headers=headers,
                json={"code": code},
            )
            resp.raise_for_status()
            return resp.json()

    async def ask_research_agent(
        self,
        question: str,
        traceparent: str | None = None,
    ) -> dict[str, Any]:
        headers = {
            "Authorization": f"Bearer {self.a2a_token}",
            "Content-Type": "application/json",
        }
        if traceparent:
            headers["traceparent"] = traceparent
        rpc_payload = {
            "jsonrpc": "2.0",
            "id": "agent-api-a2a",
            "method": "message/send",
            "params": {
                "message": {
                    "role": "user",
                    "parts": [{"kind": "text", "text": question}],
                }
            },
        }
        async with httpx.AsyncClient(timeout=60.0) as client:
            resp = await client.post(f"{self.research_url}/", headers=headers, json=rpc_payload)
            resp.raise_for_status()
            body = resp.json()

        if "error" in body:
            raise RuntimeError(f"A2A error: {body['error']}")
        task = body.get("result") or {}
        state = (task.get("status") or {}).get("state")
        if state == "failed":
            msg_parts = ((task.get("status") or {}).get("message") or {}).get("parts") or []
            err_txt = msg_parts[0].get("text", "failed") if msg_parts else "failed"
            raise RuntimeError(f"research-agent failed: {err_txt}")

        answer = ""
        sources: list[str] = []
        for art in task.get("artifacts") or []:
            name = art.get("name")
            parts = art.get("parts") or []
            if name == "answer" and parts:
                answer = str(parts[0].get("text", ""))
            elif name == "sources" and parts:
                sources = list((parts[0].get("data") or {}).get("doc_ids") or [])
        return {
            "task_id": task.get("id"),
            "state": state,
            "answer": answer,
            "sources": sources,
        }
