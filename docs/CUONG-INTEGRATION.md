# Tài liệu bàn giao tích hợp — Phần Nguyễn Tiến Cường (`codex/cuong-agent-tools`)

## 1. Cấu trúc Compose khớp PR #1 (`apps/compose.yaml`)

- File Compose duy nhất: `apps/compose.yaml` (được `scripts/lab.py` tự động nạp cùng `compose.yaml` và `data/compose.yaml`).
- Toàn bộ 6 service dùng chung image `vin-day28-apps:local` build từ `services/Dockerfile.apps` thông qua `agent-api`, bảo đảm `docker compose build agent-api && docker compose up -d --no-build` khởi động đủ 6 service.
- Dùng đúng các network từ `compose.yaml` của Huy (`core`, `agents`, `obs`, `sandbox`) và volume virtual key do `init-llm-keys` cấp (`agent-key:/run/agent:ro`, `research-key:/run/research:ro`, `embed-key:/run/embed:ro`).

| Service | Cổng host | Healthcheck | Ghi chú |
|---|---|---|---|
| `mcp-data` | `127.0.0.1:28112` | `GET /health` | 5 tool đọc (`describe_dataset`, `read_crm`, `read_erp`, `query_gold`, `get_lineage`) |
| `mcp-knowledge` | `127.0.0.1:28113` | `GET /health` | 2 tool (`search_documents`, `get_document`), lọc `min_role` trong Qdrant |
| `mcp-actions` | `127.0.0.1:28114` | `GET /health` | 1 tool ghi idempotent (`create_credit_request`), chỉ `analyst`/`admin` |
| `research-agent` | `127.0.0.1:28111` | `GET /health` | A2A JSON-RPC (`/.well-known/agent-card.json` công khai, `POST /` cần `A2A_TOKEN`) |
| `sandbox-runner` | nội bộ (`:8000`) | `GET /health` | Không publish cổng; container tạm `network=none`, `read_only`, `cap_drop=ALL`, user `65534` |
| `agent-api` | `127.0.0.1:28101` | `GET /health` | FastAPI + LangChain `create_agent` + `AsyncPostgresSaver` + HITL + Langfuse v3 |

---

## 2. Các điểm đã sửa theo review PR #3

1. **`AsyncPostgresSaver` cho luồng async**: `AgentRuntime` dùng `AsyncPostgresSaver` + `AsyncConnectionPool`, `aget_state`, `aget_tuple` và khóa theo `thread_key` (`asyncio.Lock`) để `ainvoke()` chạy được với PostgreSQL thật.
2. **Thống nhất `apps/compose.yaml`**: thay `compose.agents.yml` bằng `apps/compose.yaml` khớp network (`core`, `agents`, `obs`, `sandbox`), volume key (`/run/*/key`) và `scripts/lab.py`.
3. **Giữ `/tools/call` ở chế độ chỉ đọc**: `create_credit_request` bị chặn với HTTP 403 trên `/tools/call` cho mọi vai trò; mọi thao tác ghi bắt buộc đi qua `/chat` + `/chat/resume` (HITL).
4. **Tương thích LiteLLM + Gemini**: bỏ `temperature=0` ở cả `agent-api` và `research-agent`.

---

## 3. Tự kiểm & sinh bằng chứng CP4 / CP5

Sau khi PR #1 và PR #2 đã merge (hoặc ghép chung local):

```bash
make up
python scripts/lab.py verify --checkpoint 4-5
```
