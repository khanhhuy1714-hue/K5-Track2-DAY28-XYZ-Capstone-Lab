# Capstone Day 28 · Trợ lý dữ liệu nội bộ

Trợ lý nội bộ chạy trên Docker Compose và trả lời bằng tiếng Việt từ CRM, ERP, Gold và tài liệu chính sách. Thao tác tạo yêu cầu nâng hạn mức đi qua bước duyệt của analyst hoặc admin.

## Chạy trên máy mới

Chuẩn bị Docker Compose v2, Python 3.11+ và Make. Cấp Docker ít nhất 12 GiB RAM và 6 CPU theo đề. Các lệnh sau áp dụng sau khi ba nhánh đã hợp nhất.

```bash
git clone https://github.com/khanhhuy1714-hue/K5-Track2-DAY28-XYZ-Capstone-Lab.git
cd K5-Track2-DAY28-XYZ-Capstone-Lab
make init-env
# Điền LLM_MODEL và LLM_API_KEY vào .llm.env (ví dụ gemini/gemini-3.5-flash-lite).
make up
make test
make verify
```

PowerShell chưa có Make có thể dùng `python scripts/lab.py init-env`, `python scripts/lab.py up`, `python scripts/acceptance.py` và `python scripts/lab.py verify`. `make up` tải embedding nếu thiếu, build MinIO từ tag nguồn và chờ các dịch vụ sẵn sàng. `make models`, `make status` và `make stop` có thể chạy riêng. `make stop` giữ volumes và checkpoint.

Nếu API mô hình giới hạn số lượt gọi mỗi phút, đặt `DAY28_TEST_CASE_PAUSE_SECONDS=15` khi chạy `make test`. Trên PowerShell, đặt `$env:DAY28_TEST_CASE_PAUSE_SECONDS='15'` trước `python scripts/acceptance.py`. Kết quả lưu cả khoảng nghỉ và thời gian toàn lượt.

Khi Docker cấp dưới 12 GiB, có thể dựng từng cụm bằng `docker compose -f compose.yaml -f data/compose.yaml -f apps/compose.yaml` với `up -d pipeline`, rồi `up -d agent-api langfuse-worker prometheus grafana`. Build trước bằng `docker compose -f compose.yaml -f data/compose.yaml -f apps/compose.yaml build minio pipeline agent-api` và chạy `make models`. `python scripts/lab.py verify --checkpoint 1` kiểm riêng cụm lõi. Dùng `--checkpoint 2-3`, `4-5`, `6` hoặc `7` khi có các dịch vụ tương ứng; chạy toàn bộ trên một máy trước khi chốt CP7.

Trên CPU x86-64 có AVX2, có thể đặt `DAY28_COMPACT_EMBEDDING=1` trước `make up` hoặc `$env:DAY28_COMPACT_EMBEDDING='1'` trong PowerShell. Cấu hình này dùng Text Embeddings Inference với bản ONNX lượng tử hóa của cùng model và giữ alias `embed` 384 chiều. Pipeline lập chỉ mục lại khi đổi backend. [Text Embeddings Inference CPU](https://huggingface.co/docs/text-embeddings-inference/en/supported_models)

| Cổng (`127.0.0.1`) | Dịch vụ |
|---|---|
| 28101, 28102 | Agent API, Airflow |
| 28103, 28104 | MinIO S3, MinIO Console |
| 28105, 28106 | Grafana, Prometheus |
| 28107, 28108, 28109 | Qdrant, LiteLLM, Langfuse |
| 28111 | Research agent A2A |
| 28112, 28113, 28114 | MCP data, knowledge và actions |
| 28115, 28116 | Debezium Connect, pipeline API |

Đăng nhập Grafana và Airflow với `admin`, Langfuse với `lab@example.test`, MinIO với `day28`. Mật khẩu từng giao diện được sinh trong `.env`. Cấu hình nhà cung cấp mô hình nằm riêng trong `.llm.env`.

Huy phụ trách hạ tầng, LiteLLM, quan sát và tích hợp. Phát phụ trách CDC, dữ liệu, Airflow, lakehouse và lập chỉ mục chính sách. Cường phụ trách Agent API, MCP, A2A, duyệt người và sandbox. Xem [TEAM.md](TEAM.md) và [báo cáo](submission/REPORT.md).

## Bài toán

Một nhà phân phối thiết bị văn phòng cần trợ lý trả lời bằng tiếng Việt về khách hàng, đơn hàng, hạn mức tín dụng và chính sách nội bộ; được phép đề xuất **nâng hạn mức** nhưng chỉ ghi vào ERP sau khi người có quyền duyệt. Mọi câu trả lời phải đi qua dữ liệu thật của hệ thống (CRM/ERP -> CDC -> lakehouse Gold), có phân quyền, có vết (trace) và đo được (metrics).

## Kiến trúc hệ thống

```
Postgres(CRM,ERP) --Debezium--> Kafka --> Bronze -> Silver -> [contract] -> Gold -> publish   (Delta trên MinIO, Airflow điều phối)
Tài liệu chính sách --> embed (LiteLLM -> vLLM embedding) --> Qdrant (lọc theo vai trò)
Agent API (FastAPI + LangChain/LangGraph, nhớ hội thoại trong Postgres, duyệt người trước khi ghi)
   -> LiteLLM gateway (alias `llm` -> nhà cung cấp mô hình của nhóm: OpenRouter, OpenAI, Anthropic...) -> 3 MCP server (data / knowledge / actions) -> Postgres, Gold, Qdrant
   -> sandbox-runner (chạy Python lạ, không mạng) ; research-agent (A2A)
Prometheus + Grafana (SLO) ; Langfuse (+ClickHouse, Redis) trace
```

![Tổng quan kiến trúc](assets/diagrams/overview.png)

## Đọc theo thứ tự

1. [guides/00-SETUP-LAPTOP.md](guides/00-SETUP-LAPTOP.md) : máy, Docker, API key mô hình của nhóm, chia vai
2. [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md), [docs/SERVICES.md](docs/SERVICES.md) : kiến trúc, danh sách service, cổng, phiên bản
3. [docs/DATA-SPEC.md](docs/DATA-SPEC.md), [docs/API-SPEC.md](docs/API-SPEC.md) : dữ liệu và hợp đồng API
4. [guides/PHASES.md](guides/PHASES.md) : 7 chặng với checkpoint tự kiểm
5. [pseudocode/](pseudocode/) : thuật toán từng thành phần (không phải code để chép)
6. [tests/ACCEPTANCE.md](tests/ACCEPTANCE.md) : 10 case chấp nhận + cách giảng viên chấm
7. [RUBRIC.md](RUBRIC.md), [SUBMISSION.md](SUBMISSION.md), [TROUBLESHOOTING.md](TROUBLESHOOTING.md)

## Kiểm thử và demo

Chạy `make verify` để ghi checkpoint trong `evidence/`. Báo cáo lấy số đo từ các lần chạy đó và từ ba lượt `make test`. Demo theo luồng sửa CRM, đợi Gold tăng version, hỏi doanh thu, tạo yêu cầu nâng hạn mức, duyệt và mở trace hội thoại trên Langfuse.
