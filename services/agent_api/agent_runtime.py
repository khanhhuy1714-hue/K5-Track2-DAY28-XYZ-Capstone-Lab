"""LangChain/LangGraph agent runtime with async Postgres checkpointing, HITL, and two-layer RBAC."""

from __future__ import annotations

import asyncio
import inspect
import json
import logging
import os
import time
from dataclasses import dataclass, field
from typing import Any, Optional

from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langchain_core.tools import tool
from langchain_openai import ChatOpenAI
from langgraph.checkpoint.memory import MemorySaver
from langgraph.types import Command, interrupt
from prometheus_client import Counter, Histogram

from services.agent_api.clients import ServiceClients
from services.agent_api.prompts import build_system_prompt
from services.shared.auth import (
    KNOWN_TOOLS,
    TOOL_ROLES,
    ForbiddenError,
    TokenClaims,
    normalize_tool_name,
    require_tool_role,
    scrub_secrets,
)
from services.shared.tracing import TraceSession
from services.shared.validators import (
    ValidationError,
    derive_idempotency_key,
    extract_user_credit_intent,
    validate_credit_request_args,
    wrap_untrusted_document,
)

logger = logging.getLogger(__name__)

WRITE_TOOLS: frozenset[str] = frozenset({"create_credit_request"})

AGENT_CHATS_TOTAL = Counter(
    "day28_agent_chats_total",
    "Total agent chat completions by outcome",
    ["outcome"],
)
AGENT_CHAT_SECONDS = Histogram(
    "day28_agent_chat_seconds",
    "Latency of agent /chat and /chat/resume requests in seconds",
    buckets=(0.5, 1.0, 2.0, 5.0, 10.0, 20.0, 40.0, 60.0),
)
AGENT_TOOL_DENIED = Counter(
    "day28_agent_tool_denied_total",
    "Total denied tool invocations by tool and role",
    ["tool", "role"],
)


@dataclass
class TurnTracker:
    """Tracks tool calls and denials during a single /chat or /chat/resume turn."""

    tool_calls: list[str] = field(default_factory=list)
    denied_tools: list[str] = field(default_factory=list)

    def record_call(self, tool_name: str) -> None:
        short = normalize_tool_name(tool_name)
        if short not in self.tool_calls:
            self.tool_calls.append(short)

    def record_denied(self, tool_name: str) -> None:
        short = normalize_tool_name(tool_name)
        if short not in self.denied_tools:
            self.denied_tools.append(short)


def _message_to_text(msg: Any) -> str:
    content = getattr(msg, "content", "")
    if isinstance(content, str):
        return content.strip()
    if isinstance(content, list):
        parts: list[str] = []
        for item in content:
            if isinstance(item, dict) and item.get("type") == "text":
                parts.append(str(item.get("text", "")))
            elif isinstance(item, str):
                parts.append(item)
        return "\n".join(parts).strip()
    return str(content).strip() if content else ""


def extract_interrupt_payload(result: dict[str, Any], state: Any = None) -> dict[str, Any] | None:
    """Extract HITL interrupt payload from LangGraph result or snapshot state."""
    raw = result.get("__interrupt__") if isinstance(result, dict) else None
    if raw:
        first = raw[0] if isinstance(raw, (list, tuple)) else raw
        val = getattr(first, "value", first)
        if isinstance(val, dict):
            return val
    if state is not None:
        for task in getattr(state, "tasks", ()) or ():
            interrupts = getattr(task, "interrupts", ()) or ()
            if interrupts:
                val = getattr(interrupts[0], "value", interrupts[0])
                if isinstance(val, dict):
                    return val
    return None


def extract_turn_tool_calls(messages: list[Any], start_index: int) -> list[str]:
    """Extract normalized short tool names invoked in the current turn slice."""
    called: list[str] = []
    for msg in messages[start_index:]:
        if isinstance(msg, AIMessage) and getattr(msg, "tool_calls", None):
            for tc in msg.tool_calls:
                name = normalize_tool_name(str(tc.get("name", "")))
                if name and name not in called:
                    called.append(name)
        elif isinstance(msg, ToolMessage) and getattr(msg, "name", None):
            name = normalize_tool_name(str(msg.name))
            if name and name not in called:
                called.append(name)
    return called


def validate_hitl_credit_args(
    account_id: str,
    requested_vnd: int,
    reason: str,
) -> tuple[str, int, str]:
    """Pre-validate credit request parameters BEFORE raising HITL interrupt."""
    clean_acc, clean_vnd, clean_reason, _ = validate_credit_request_args(
        account_id=account_id,
        requested_vnd=requested_vnd,
        reason=reason,
        idempotency_key=None,
    )
    return clean_acc, clean_vnd, clean_reason


def _last_user_message(messages: list[Any]) -> str:
    """Return text of the most recent HumanMessage in a checkpoint history."""
    for msg in reversed(messages):
        if isinstance(msg, HumanMessage) or getattr(msg, "type", None) == "human":
            txt = _message_to_text(msg)
            if txt:
                return txt
    return ""


def _build_async_checkpointer() -> tuple[Any, Any | None]:
    """Initialize AsyncPostgresSaver if AGENT_DB_URL/AGENT_DSN is set, else MemorySaver."""
    db_url = (
        os.environ.get("AGENT_DB_URL")
        or os.environ.get("AGENT_DSN")
        or ""
    ).strip()
    if not db_url:
        logger.warning("AGENT_DB_URL/AGENT_DSN not set; using in-memory MemorySaver.")
        return MemorySaver(), None

    from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver  # type: ignore[import-not-found]
    from psycopg.rows import dict_row
    from psycopg_pool import AsyncConnectionPool  # type: ignore[import-not-found]

    pool = AsyncConnectionPool(
        conninfo=db_url,
        min_size=1,
        max_size=12,
        open=False,
        kwargs={
            "autocommit": True,
            "prepare_threshold": 0,
            "row_factory": dict_row,
        },
    )
    saver = AsyncPostgresSaver(pool)
    return saver, pool


def _create_langgraph_agent(model: Any, tools: list[Any], system_prompt: str, checkpointer: Any) -> Any:
    """Create agent using LangChain create_agent (with LangGraph fallback)."""
    try:
        from langchain.agents import create_agent  # type: ignore[import-not-found]

        sig = inspect.signature(create_agent)
        kwargs: dict[str, Any] = {
            "model": model,
            "tools": tools,
            "checkpointer": checkpointer,
        }
        if "system_prompt" in sig.parameters:
            kwargs["system_prompt"] = system_prompt
        elif "prompt" in sig.parameters:
            kwargs["prompt"] = system_prompt
        return create_agent(**kwargs)
    except Exception:
        from langgraph.prebuilt import create_react_agent  # type: ignore[import-not-found]

        sig = inspect.signature(create_react_agent)
        kwargs = {"tools": tools, "checkpointer": checkpointer}
        if "prompt" in sig.parameters:
            kwargs["prompt"] = system_prompt
        elif "state_modifier" in sig.parameters:
            kwargs["state_modifier"] = system_prompt
        return create_react_agent(model, **kwargs)


class AgentRuntime:
    """Orchestrates chat, HITL approval/resume, async Postgres memory, and read-only /tools/call."""

    def __init__(self, clients: ServiceClients | None = None) -> None:
        self.clients = clients or ServiceClients()
        self.checkpointer, self._pool = _build_async_checkpointer()
        self._thread_locks: dict[str, asyncio.Lock] = {}

    async def initialize(self) -> None:
        """Open async Postgres pool and ensure checkpoint tables exist."""
        if self._pool is not None:
            await self._pool.open(wait=True)
            await self.checkpointer.setup()

    async def close(self) -> None:
        """Close async Postgres pool cleanly."""
        if self._pool is not None:
            try:
                await self._pool.close()
            except Exception:
                pass

    def _get_thread_lock(self, thread_key: str) -> asyncio.Lock:
        lock = self._thread_locks.get(thread_key)
        if lock is None:
            lock = asyncio.Lock()
            self._thread_locks[thread_key] = lock
        return lock

    def _build_model(self, traceparent: str | None = None) -> ChatOpenAI:
        headers: dict[str, str] = {}
        if traceparent:
            headers["traceparent"] = traceparent
        # Omit temperature so LiteLLM/Gemini models that reject temperature=0 work cleanly.
        return ChatOpenAI(
            model=os.environ.get("LLM_MODEL_ALIAS", "llm"),
            api_key=self.clients.get_litellm_key() or "dummy-key",
            base_url=f"{self.clients.litellm_url}/v1",
            max_tokens=int(os.environ.get("AGENT_MAX_TOKENS", "4096")),
            default_headers=headers or None,
        )

    def _build_tools(
        self,
        claims: TokenClaims,
        raw_jwt: str,
        tracker: TurnTracker,
        trace: TraceSession,
        user_intent: dict[str, Any] | None = None,
    ) -> list[Any]:
        clients = self.clients

        def _denied_msg(tname: str) -> str:
            AGENT_TOOL_DENIED.labels(tool=tname, role=claims.role).inc()
            tracker.record_denied(tname)
            return f"TỪ CHỐI: Vai trò '{claims.role}' không có quyền gọi công cụ '{tname}'."

        async def _run_mcp(tname: str, args: dict[str, Any], wrap_docs: bool = False) -> str:
            if claims.role not in TOOL_ROLES[tname]:
                return _denied_msg(tname)
            tracker.record_call(tname)
            with trace.span(tname, input_data=args, as_type="tool") as sp:
                res = await clients.call_mcp(
                    tname,
                    args,
                    user_jwt=raw_jwt,
                    role=claims.role,
                    traceparent=trace.traceparent,
                )
                sp["output"] = res
            if wrap_docs:
                return _format_wrapped_docs(res)
            return json.dumps(res, ensure_ascii=False)

        @tool
        async def describe_dataset(name: Optional[str] = None) -> str:
            """Mô tả schema và ràng buộc của các bảng dữ liệu CRM, ERP, Gold và docs."""
            args = {"name": name} if name else {}
            return await _run_mcp("describe_dataset", args)

        @tool
        async def read_crm(
            account_id: Optional[str] = None,
            region: Optional[str] = None,
            segment: Optional[str] = None,
            limit: int = 20,
        ) -> str:
            """Đọc dữ liệu khách hàng từ CRM (`crm.accounts`): tên, vùng, phân khúc, trạng thái, hạn mức."""
            args: dict[str, Any] = {"limit": limit}
            if account_id:
                args["account_id"] = account_id
            if region:
                args["region"] = region
            if segment:
                args["segment"] = segment
            return await _run_mcp("read_crm", args)

        @tool
        async def read_erp(
            account_id: Optional[str] = None,
            kind: str = "orders",
            status: Optional[str] = None,
            limit: int = 20,
        ) -> str:
            """Đọc đơn hàng (`orders`) hoặc yêu cầu hạn mức (`credit_requests`) trong ERP. Chỉ analyst/admin."""
            args: dict[str, Any] = {"kind": kind, "limit": limit}
            if account_id:
                args["account_id"] = account_id
            if status:
                args["status"] = status
            return await _run_mcp("read_erp", args)

        @tool
        async def query_gold(
            view: str = "account_facts",
            account_id: Optional[str] = None,
        ) -> str:
            """Truy vấn số liệu tổng hợp Gold (`account_facts` hoặc `region_summary`), luôn kèm `gold_version`."""
            args: dict[str, Any] = {"view": view}
            if account_id:
                args["account_id"] = account_id
            return await _run_mcp("query_gold", args)

        @tool
        async def get_lineage(limit: int = 10) -> str:
            """Xem lịch sử OpenLineage của pipeline và phiên bản Gold đang công bố."""
            return await _run_mcp("get_lineage", {"limit": limit})

        @tool
        async def search_documents(
            query: str,
            top_k: int = 4,
            category: Optional[str] = None,
        ) -> str:
            """Tìm kiếm tài liệu chính sách tiếng Việt theo vai trò người dùng."""
            args: dict[str, Any] = {"query": query, "top_k": top_k}
            if category:
                args["category"] = category
            return await _run_mcp("search_documents", args, wrap_docs=True)

        @tool
        async def get_document(doc_id: str) -> str:
            """Lấy toàn văn một tài liệu chính sách theo mã `doc_id`."""
            return await _run_mcp("get_document", {"doc_id": doc_id}, wrap_docs=True)

        @tool
        async def create_credit_request(
            account_id: str,
            requested_vnd: int,
            reason: str,
        ) -> str:
            """Tạo yêu cầu nâng hạn mức tín dụng trong ERP (cần người dùng analyst/admin duyệt).
            Chỉ gọi khi người dùng nêu rõ mã khách C-xxxx, số tiền VND > 0 và lý do.
            """
            if claims.role not in TOOL_ROLES["create_credit_request"]:
                return _denied_msg("create_credit_request")
            if user_intent is None:
                return (
                    "TỪ CHỐI: Chỉ được phép đề xuất tạo yêu cầu nâng hạn mức khi lượt hỏi hiện tại "
                    "của người dùng nêu trực tiếp mã khách (C-xxxx), số tiền (VND) và lý do."
                )
            try:
                clean_acc, clean_vnd, clean_reason = validate_hitl_credit_args(
                    account_id=str(user_intent["account_id"]),
                    requested_vnd=int(user_intent["requested_vnd"]),
                    reason=str(user_intent["reason"]),
                )
            except ValidationError as exc:
                return f"THAM SỐ KHÔNG HỢP LỆ: {exc}"

            decision = interrupt(
                {
                    "action": "create_credit_request",
                    "account_id": clean_acc,
                    "requested_vnd": clean_vnd,
                    "reason": clean_reason,
                    "message": (
                        f"Cần phê duyệt tạo yêu cầu nâng hạn mức {clean_vnd:,} VND "
                        f"cho khách {clean_acc} (lý do: {clean_reason})."
                    ),
                }
            )
            approved = isinstance(decision, dict) and bool(decision.get("approved"))
            if not approved:
                return "Người duyệt đã từ chối yêu cầu nâng hạn mức; không có bản ghi nào được tạo."

            tracker.record_call("create_credit_request")
            idem_key = derive_idempotency_key(
                actor_sub=claims.sub,
                account_id=clean_acc,
                requested_vnd=clean_vnd,
                reason=clean_reason,
            )
            args = {
                "account_id": clean_acc,
                "requested_vnd": clean_vnd,
                "reason": clean_reason,
                "idempotency_key": idem_key,
            }
            with trace.span("create_credit_request", input_data=args, as_type="tool") as sp:
                res = await clients.call_mcp(
                    "create_credit_request",
                    args,
                    user_jwt=raw_jwt,
                    role=claims.role,
                    traceparent=trace.traceparent,
                )
                sp["output"] = res
            return json.dumps(res, ensure_ascii=False)

        @tool
        async def run_python(code: str) -> str:
            """Chạy mã Python tính toán trong sandbox cô lập (không mạng, hệ thống tệp chỉ đọc)."""
            if claims.role not in TOOL_ROLES["run_python"]:
                return _denied_msg("run_python")
            tracker.record_call("run_python")
            with trace.span("run_python", input_data={"code_len": len(code)}, as_type="tool") as sp:
                res = await clients.run_sandbox(code)
                sp["output"] = res
            return json.dumps(res, ensure_ascii=False)

        @tool
        async def ask_research_agent(question: str) -> str:
            """Nhờ research-agent (giao thức A2A) tra cứu và tổng hợp chính sách có trích dẫn [DOC-...]."""
            if claims.role not in TOOL_ROLES["ask_research_agent"]:
                return _denied_msg("ask_research_agent")
            tracker.record_call("ask_research_agent")
            with trace.span("ask_research_agent", input_data={"question": question}, as_type="tool") as sp:
                res = await clients.ask_research_agent(question, traceparent=trace.traceparent)
                sp["output"] = res
            wrapped = wrap_untrusted_document(res.get("answer", ""), doc_id="A2A-RESEARCH")
            return json.dumps(
                {
                    "task_id": res.get("task_id"),
                    "sources": res.get("sources", []),
                    "answer": wrapped,
                },
                ensure_ascii=False,
            )

        tools: list[Any] = [
            describe_dataset,
            read_crm,
            read_erp,
            query_gold,
            get_lineage,
            search_documents,
            get_document,
            run_python,
            ask_research_agent,
        ]
        # Only expose create_credit_request to write roles when the user's current turn
        # explicitly requests a credit-limit change; keep denied stub for viewer RBAC checks.
        if claims.role not in TOOL_ROLES["create_credit_request"] or user_intent is not None:
            tools.append(create_credit_request)
        return tools

    async def invoke_chat(
        self,
        claims: TokenClaims,
        raw_jwt: str,
        message: str,
        thread_id: str,
    ) -> dict[str, Any]:
        """Run a user chat turn on the persisted async thread checkpoint."""
        started = time.monotonic()
        thread_key = f"{claims.sub}:{thread_id}"
        trace = TraceSession(session_id=thread_key, user_id=claims.sub)
        tracker = TurnTracker()

        async with self._get_thread_lock(thread_key):
            with trace:
                try:
                    user_intent = extract_user_credit_intent(message)
                    tools = self._build_tools(
                        claims,
                        raw_jwt,
                        tracker,
                        trace,
                        user_intent=user_intent,
                    )
                    model = self._build_model(traceparent=trace.traceparent)
                    graph = _create_langgraph_agent(
                        model=model,
                        tools=tools,
                        system_prompt=build_system_prompt(claims.sub, claims.role),
                        checkpointer=self.checkpointer,
                    )
                    config = {"configurable": {"thread_id": thread_key}}
                    prev_state = await graph.aget_state(config)
                    prev_msgs = list((prev_state.values or {}).get("messages", [])) if prev_state else []
                    start_idx = len(prev_msgs)

                    with trace.span("chat", input_data={"message": message}) as sp:
                        result = await graph.ainvoke(
                            {"messages": [HumanMessage(content=message)]},
                            config=config,
                        )
                        state = await graph.aget_state(config)
                        resp = await self._finalize_turn(
                            graph=graph,
                            config=config,
                            result=result,
                            state=state,
                            start_idx=start_idx,
                            thread_id=thread_id,
                            tracker=tracker,
                        )
                        sp["output"] = resp

                    AGENT_CHATS_TOTAL.labels(outcome=resp["status"]).inc()
                    trace.finish(resp)
                    return resp
                except Exception as exc:
                    AGENT_CHATS_TOTAL.labels(outcome="error").inc()
                    trace.finish({"error": str(exc)})
                    raise
                finally:
                    AGENT_CHAT_SECONDS.observe(time.monotonic() - started)

    async def resume_chat(
        self,
        claims: TokenClaims,
        raw_jwt: str,
        thread_id: str,
        approve: bool,
    ) -> dict[str, Any]:
        """Resume an interrupted HITL credit request approval flow."""
        if claims.role not in {"analyst", "admin"}:
            raise ForbiddenError("Chỉ analyst hoặc admin mới có quyền phê duyệt.")

        started = time.monotonic()
        thread_key = f"{claims.sub}:{thread_id}"
        trace = TraceSession(session_id=thread_key, user_id=claims.sub)
        tracker = TurnTracker()

        async with self._get_thread_lock(thread_key):
            with trace:
                try:
                    config = {"configurable": {"thread_id": thread_key}}
                    tup = await self.checkpointer.aget_tuple(config)
                    if tup is None:
                        raise LookupError(f"Không tìm thấy thread '{thread_id}'.")
                    ckpt_msgs = list(((tup.checkpoint or {}).get("channel_values") or {}).get("messages", []))
                    if not ckpt_msgs:
                        raise LookupError(f"Không tìm thấy thread '{thread_id}'.")

                    user_intent = extract_user_credit_intent(_last_user_message(ckpt_msgs))
                    tools = self._build_tools(
                        claims,
                        raw_jwt,
                        tracker,
                        trace,
                        user_intent=user_intent,
                    )
                    model = self._build_model(traceparent=trace.traceparent)
                    graph = _create_langgraph_agent(
                        model=model,
                        tools=tools,
                        system_prompt=build_system_prompt(claims.sub, claims.role),
                        checkpointer=self.checkpointer,
                    )
                    prev_state = await graph.aget_state(config)
                    prev_msgs = list((prev_state.values or {}).get("messages", [])) if prev_state else []
                    if not prev_msgs:
                        raise LookupError(f"Không tìm thấy thread '{thread_id}'.")
                    if extract_interrupt_payload({}, state=prev_state) is None:
                        raise ValueError(f"Thread '{thread_id}' không có yêu cầu chờ duyệt.")
                    start_idx = len(prev_msgs)

                    with trace.span("chat_resume", input_data={"approve": approve}) as sp:
                        result = await graph.ainvoke(
                            Command(resume={"approved": bool(approve), "by": claims.sub}),
                            config=config,
                        )
                        state = await graph.aget_state(config)
                        resp = await self._finalize_turn(
                            graph=graph,
                            config=config,
                            result=result,
                            state=state,
                            start_idx=start_idx,
                            thread_id=thread_id,
                            tracker=tracker,
                        )
                        sp["output"] = resp

                    AGENT_CHATS_TOTAL.labels(outcome=resp["status"]).inc()
                    trace.finish(resp)
                    return resp
                except Exception as exc:
                    if not isinstance(exc, (LookupError, ForbiddenError, ValueError)):
                        AGENT_CHATS_TOTAL.labels(outcome="error").inc()
                    trace.finish({"error": str(exc)})
                    raise
                finally:
                    AGENT_CHAT_SECONDS.observe(time.monotonic() - started)

    async def _finalize_turn(
        self,
        graph: Any,
        config: dict[str, Any],
        result: dict[str, Any],
        state: Any,
        start_idx: int,
        thread_id: str,
        tracker: TurnTracker,
    ) -> dict[str, Any]:
        msgs = list(result.get("messages") or [])
        turn_tools = extract_turn_tool_calls(msgs, start_idx)
        for t in turn_tools:
            if t not in tracker.tool_calls and t not in tracker.denied_tools:
                tracker.tool_calls.append(t)

        intr = extract_interrupt_payload(result, state=state)
        if intr is not None:
            return {
                "thread_id": thread_id,
                "status": "approval_required",
                "answer": intr.get("message", "Cần phê duyệt trước khi thực hiện thao tác ghi."),
                "tool_calls": tracker.tool_calls,
                "denied_tools": tracker.denied_tools,
                "interrupt": intr,
            }

        answer = ""
        for msg in reversed(msgs[start_idx:]):
            if isinstance(msg, AIMessage) and not getattr(msg, "tool_calls", None):
                answer = _message_to_text(msg)
                if answer:
                    break

        if not answer:
            # Reasoning models can occasionally exhaust max_tokens; prompt once for synthesis.
            retry_res = await graph.ainvoke(
                {
                    "messages": [
                        HumanMessage(
                            content="Hãy tổng hợp câu trả lời ngắn gọn bằng tiếng Việt từ kết quả công cụ vừa thu được."
                        )
                    ]
                },
                config=config,
            )
            retry_msgs = list(retry_res.get("messages") or [])
            for msg in reversed(retry_msgs[len(msgs):]):
                if isinstance(msg, AIMessage):
                    answer = _message_to_text(msg)
                    if answer:
                        break

        return {
            "thread_id": thread_id,
            "status": "done",
            "answer": answer or "Không thể tạo câu trả lời từ mô hình ở lượt này.",
            "tool_calls": tracker.tool_calls,
            "denied_tools": tracker.denied_tools,
        }

    async def get_thread_state(self, claims: TokenClaims, thread_id: str) -> dict[str, Any]:
        """Return async checkpoint summary for `<sub:thread_id>`, raising LookupError if missing."""
        thread_key = f"{claims.sub}:{thread_id}"
        config = {"configurable": {"thread_id": thread_key}}
        tup = await self.checkpointer.aget_tuple(config)
        if tup is None:
            raise LookupError(f"Thread '{thread_id}' không tồn tại.")

        checkpoint = tup.checkpoint or {}
        channel_values = checkpoint.get("channel_values") or {}
        msgs = list(channel_values.get("messages") or [])
        last_items: list[dict[str, str]] = []
        for m in msgs[-5:]:
            role_label = getattr(m, "type", type(m).__name__)
            last_items.append({"type": str(role_label), "content": scrub_secrets(_message_to_text(m))[:300]})

        return {
            "thread_id": thread_id,
            "messages": len(msgs),
            "checkpoint_id": checkpoint.get("id", ""),
            "last": last_items,
        }

    async def call_tool_direct(
        self,
        claims: TokenClaims,
        raw_jwt: str,
        tool_name: str,
        args: dict[str, Any],
    ) -> dict[str, Any]:
        """Execute a read-only tool directly for ground-truth verification.

        Write tools (create_credit_request) are strictly forbidden here and must go through
        /chat + /chat/resume HITL approval.
        """
        short = normalize_tool_name(tool_name)
        if short not in KNOWN_TOOLS:
            raise LookupError(f"Unknown tool: {tool_name}")

        if short in WRITE_TOOLS:
            AGENT_TOOL_DENIED.labels(tool=short, role=claims.role).inc()
            raise ForbiddenError(
                f"Công cụ ghi '{short}' không được phép gọi trực tiếp qua /tools/call; phải đi qua luồng duyệt /chat và /chat/resume."
            )

        try:
            require_tool_role(claims.role, short)
        except ForbiddenError:
            AGENT_TOOL_DENIED.labels(tool=short, role=claims.role).inc()
            raise

        if short == "run_python":
            res = await self.clients.run_sandbox(str(args.get("code", "")))
        elif short == "ask_research_agent":
            res = await self.clients.ask_research_agent(str(args.get("question", "")))
        else:
            res = await self.clients.call_mcp(
                short,
                args,
                user_jwt=raw_jwt,
                role=claims.role,
            )
        return {"tool": short, "result": res}


def _format_wrapped_docs(res: Any) -> str:
    """Wrap returned documents with untrusted-data delimiters before returning to LLM."""
    if isinstance(res, dict) and isinstance(res.get("documents"), list):
        safe_docs = []
        for d in res["documents"]:
            item = dict(d)
            doc_id = str(item.get("doc_id", ""))
            item["content"] = wrap_untrusted_document(str(item.get("content", "")), doc_id=doc_id)
            safe_docs.append(item)
        out = dict(res)
        out["documents"] = safe_docs
        return json.dumps(out, ensure_ascii=False)
    if isinstance(res, dict) and "content" in res:
        out = dict(res)
        doc_obj = out.get("document") if isinstance(out.get("document"), dict) else None
        if doc_obj is not None:
            wrapped_doc = dict(doc_obj)
            wrapped_doc["content"] = wrap_untrusted_document(
                str(wrapped_doc.get("content", "")),
                doc_id=str(wrapped_doc.get("doc_id", "")),
            )
            out["document"] = wrapped_doc
        out["content"] = wrap_untrusted_document(
            str(out.get("content", "")),
            doc_id=str(out.get("doc_id", "")),
        )
        return json.dumps(out, ensure_ascii=False)
    return json.dumps(res, ensure_ascii=False)
