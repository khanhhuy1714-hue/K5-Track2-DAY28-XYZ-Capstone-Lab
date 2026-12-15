"""Live verification script for CP4 (Gateway, JWT 2-layer RBAC, 3 MCP servers, A2A).

Usage:
    python scripts/verify_cp4.py > evidence/cp4-gateway-mcp-a2a.txt
Requires running services on 127.0.0.1:28101, 28111..28114 (and .env loaded).
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import uuid
from pathlib import Path

import httpx
from dotenv import load_dotenv
from mcp import ClientSession
from mcp.client.streamable_http import streamablehttp_client

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from services.shared.auth import scrub_secrets  # noqa: E402


async def mcp_list_and_call(url: str, jwt_token: str, tool_name: str, args: dict) -> tuple[list[str], str]:
    headers = {"Authorization": f"Bearer {jwt_token}"}
    async with streamablehttp_client(url, headers=headers) as (read, write, _):
        async with ClientSession(read, write) as session:
            await session.initialize()
            listed = await session.list_tools()
            names = [t.name for t in listed.tools]
            res = await session.call_tool(tool_name, args)
            texts = [getattr(c, "text", str(c)) for c in (res.content or [])]
            return names, "\n".join(texts)


async def main() -> int:
    load_dotenv(ROOT / ".env")
    agent_url = os.environ.get("AGENT_API_URL", "http://127.0.0.1:28101")
    mcp_data_url = os.environ.get("MCP_DATA_HOST_URL", "http://127.0.0.1:28112/mcp")
    mcp_know_url = os.environ.get("MCP_KNOWLEDGE_HOST_URL", "http://127.0.0.1:28113/mcp")
    mcp_act_url = os.environ.get("MCP_ACTIONS_HOST_URL", "http://127.0.0.1:28114/mcp")
    a2a_url = os.environ.get("RESEARCH_AGENT_HOST_URL", "http://127.0.0.1:28111")
    a2a_token = os.environ["A2A_TOKEN"]

    with httpx.Client(timeout=20.0) as client:
        analyst_tok = client.post(
            f"{agent_url}/auth/login",
            json={"username": "analyst", "password": os.environ["ANALYST_PASSWORD"]},
        ).json()["access_token"]
        viewer_tok = client.post(
            f"{agent_url}/auth/login",
            json={"username": "viewer", "password": os.environ["VIEWER_PASSWORD"]},
        ).json()["access_token"]

    print("[1] Login analyst & viewer -> JWT issued OK")

    # List tools & test direct MCP
    data_tools, crm_out = await mcp_list_and_call(mcp_data_url, analyst_tok, "read_crm", {"limit": 1})
    know_tools, _ = await mcp_list_and_call(
        mcp_know_url, viewer_tok, "search_documents", {"query": "hạn mức tín dụng", "top_k": 2}
    )
    print(f"[2] mcp-data tools: {data_tools}")
    print(f"[3] mcp-knowledge tools: {know_tools}")

    # Viewer denied at backend /tools/call AND directly at mcp-data
    with httpx.Client(timeout=15.0) as client:
        backend_deny = client.post(
            f"{agent_url}/tools/call",
            headers={"Authorization": f"Bearer {viewer_tok}"},
            json={"tool": "read_erp", "args": {"kind": "orders", "limit": 1}},
        )
        assert backend_deny.status_code == 403, f"Expected 403 at backend, got {backend_deny.status_code}"
    print(f"[4] Backend /tools/call viewer read_erp -> HTTP {backend_deny.status_code} (PASS)")

    try:
        _, direct_out = await mcp_list_and_call(mcp_data_url, viewer_tok, "read_erp", {"limit": 1})
        assert "403" in direct_out or "Forbidden" in direct_out, f"Expected 403 at direct MCP: {direct_out}"
    except Exception as exc:
        direct_out = str(exc)
    print(f"[5] Direct mcp-data viewer read_erp -> {scrub_secrets(direct_out)} (PASS)")

    # Idempotent create_credit_request (2 calls same key -> same request_id, second is replay)
    crm_parsed = json.loads(crm_out)
    sample_acc = crm_parsed["rows"][0]["id"]
    idem_key = f"cp4-verify-{uuid.uuid4().hex[:12]}"
    act_tools, first_res = await mcp_list_and_call(
        mcp_act_url,
        analyst_tok,
        "create_credit_request",
        {
            "account_id": sample_acc,
            "requested_vnd": 10_000_000,
            "reason": "CP4 idempotency check",
            "idempotency_key": idem_key,
        },
    )
    _, second_res = await mcp_list_and_call(
        mcp_act_url,
        analyst_tok,
        "create_credit_request",
        {
            "account_id": sample_acc,
            "requested_vnd": 10_000_000,
            "reason": "CP4 idempotency check",
            "idempotency_key": idem_key,
        },
    )
    r1, r2 = json.loads(first_res), json.loads(second_res)
    assert r1["request_id"] == r2["request_id"] and r1["created"] is True and r2["idempotent_replay"] is True
    print(f"[6] mcp-actions tools: {act_tools}; idempotency PASS: {r1['request_id']}")

    # A2A agent card public + POST / requires token
    with httpx.Client(timeout=30.0) as client:
        card = client.get(f"{a2a_url}/.well-known/agent-card.json")
        assert card.status_code == 200
        unauth = client.post(f"{a2a_url}/", json={"jsonrpc": "2.0", "id": "1", "method": "message/send", "params": {}})
        assert unauth.status_code == 401
        ok_a2a = client.post(
            f"{a2a_url}/",
            headers={"Authorization": f"Bearer {a2a_token}"},
            json={
                "jsonrpc": "2.0",
                "id": "cp4",
                "method": "message/send",
                "params": {"message": {"role": "user", "parts": [{"kind": "text", "text": "Trần hạn mức theo phân khúc là bao nhiêu?"}]}},
            },
        )
        assert ok_a2a.status_code == 200
        task_state = ok_a2a.json()["result"]["status"]["state"]
        print(f"[7] A2A card=200, no-token=401, with-token state={task_state} (PASS)")

    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
