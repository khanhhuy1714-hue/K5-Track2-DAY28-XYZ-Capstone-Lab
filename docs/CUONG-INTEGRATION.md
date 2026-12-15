# Tài liệu bàn giao tích hợp — Phần Nguyễn Tiến Cường (`codex/cuong-agent-tools`)

## 1. Các service đã triển khai

| Service | Thư mục | Cổng host | Healthcheck | Ghi chú |
|---|---|---|---|---|
| `mcp-data` | `services/mcp_data/` | `127.0.0.1:28112` | `GET /health` | 5 tool đọc (`describe_dataset`, `read_crm`, `read_erp`, `query_gold`, `get_lineage`) |
| `mcp-knowledge` | `services/mcp_knowledge/` | `127.0.0.1:28113` | `GET /health` | 2 tool (`search_documents`, `get_document`), lọc `min_role` trong Qdrant |
| `mcp-actions` | `services/mcp_actions/` | `127.0.0.1:28114` | `GET /health` | 1 tool ghi idempotent (`create_credit_request`), chỉ `analyst`/`admin` |
| `research-agent` | `services/research_agent/` | `127.0.0.1:28111` | `GET /health` | A2A JSON-RPC (`/.well-known/agent-card.json` công khai, `POST /` cần `A2A_TOKEN`) |
| `sandbox-runner` | `services/sandbox_runner/` | nội bộ (`:8000`) | `GET /health` | Không publish cổng; container tạm `network=none`, `read_only`, `cap_drop=ALL`, user `65534` |
| `agent-api` | `services/agent_api/` | `127.0.0.1:28101` | `GET /health` | FastAPI + LangChain/LangGraph + PostgresSaver + HITL interrupt + Langfuse |

Compose fragment nằm tại `compose.agents.yml`.

---

## 2. Yêu cầu từ phần của Huy (Platform / Gateway / Observability)

1. **PostgreSQL bootstrap**:
   - DB `capstone`: có các bảng `crm.accounts`, `erp.orders`, `erp.credit_requests`, `serving.account_features`.
   - User `agent_app` (mật khẩu `APP_DB_PASSWORD`): quyền `SELECT` trên `crm.accounts`, `erp.orders`, `erp.credit_requests`, `serving.account_features` và **CHỈ `INSERT`** trên `erp.credit_requests`.
   - DB `agent`: user `agent_state` (mật khẩu `AGENT_DB_PASSWORD`), có toàn quyền trên DB `agent` để `PostgresSaver.setup()` tạo bảng checkpoint.
2. **LiteLLM config (`/mcp` + `llm` + `embed`)**:
   - Khai báo `mcp_servers` trong `litellm_config.yaml` để gom 3 MCP server sau một endpoint `/mcp` và cho phép chuyển tiếp header JWT:
     ```yaml
     mcp_servers:
       mcp-data:
         url: http://mcp-data:8000/mcp
         transport: http
         extra_headers: ["x-mcp-mcp-data-authorization", "traceparent"]
       mcp-knowledge:
         url: http://mcp-knowledge:8000/mcp
         transport: http
         extra_headers: ["x-mcp-mcp-knowledge-authorization", "traceparent"]
       mcp-actions:
         url: http://mcp-actions:8000/mcp
         transport: http
         extra_headers: ["x-mcp-mcp-actions-authorization", "traceparent"]
     ```
   - `agent-api` mặc định đi qua `LITELLM_MCP_URL=http://litellm:4000/mcp` và tự fallback sang URL nội bộ từng MCP server nếu gateway chưa bật hoặc đặt `USE_DIRECT_MCP=true`.
   - Virtual keys: `AGENT_LITELLM_KEY` (ngân sách tham khảo 1.0 USD), `RESEARCH_LITELLM_KEY` (0.5 USD), `MCP_KNOWLEDGE_LITELLM_KEY` (dùng cho alias `embed`).
3. **Prometheus targets**:
   - Scrape `/metrics` của `agent-api:8000`, `mcp-data:8000`, `mcp-knowledge:8000`, `mcp-actions:8000`, `research-agent:8000`, `sandbox-runner:8000`.
   - Đã xuất đủ các metric chuẩn: `day28_agent_chats_total`, `day28_agent_chat_seconds`, `day28_agent_tool_denied_total`, `day28_sandbox_runs_total`, `day28_a2a_tasks_total`.

---

## 3. Yêu cầu từ phần của Phát (Data / Pipeline / Qdrant)

1. **`pipeline` HTTP API** (`http://pipeline:8000` với `Authorization: Bearer ${PIPELINE_TOKEN}`):
   - `GET /tables`, `GET /publication`, `GET /facts/{account_id}`, `GET /gold/region_summary`, `GET /lineage/events?limit=`.
2. **Qdrant collection `docs`**:
   - Vector size `384` (cosine), embed qua LiteLLM alias `embed`.
   - Payload có các trường `doc_id` (hoặc `id`), `title`, `category`, `min_role` (`viewer|analyst|admin`), `content`, và đã tạo payload index cho `doc_id`, `category`, `min_role`.

---

## 4. Tự kiểm & sinh bằng chứng CP4 / CP5

Sau khi cả hệ thống đã `up` và chạy xong CP1–CP3:

```bash
python scripts/verify_cp4.py | tee evidence/cp4-gateway-mcp-a2a.txt
python scripts/verify_cp5_security.py | tee evidence/cp5-agent-security.txt
```
