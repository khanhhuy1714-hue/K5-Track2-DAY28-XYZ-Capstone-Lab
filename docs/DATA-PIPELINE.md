# Data Lakehouse, CDC & Document Indexing Specification

Phụ trách: **Trần Hoàng Phát · 2A202603536** (`feat/phat-data-lakehouse`).

## 1. Định nghĩa doanh thu xác nhận (`confirmed_total_vnd`)

Theo yêu cầu nhất quán trong [docs/DATA-SPEC.md](DATA-SPEC.md), hệ thống áp dụng định nghĩa sau trên **tất cả** các tầng (`gold/account_facts`, `gold/region_summary`, `serving.account_features`, `GET /facts/{account_id}`, và câu trả lời của Agent):

- `confirmed_order_count` = `COUNT(*)` các đơn hàng trong `silver/orders` có `status IN ('confirmed', 'paid')`.
- `confirmed_total_vnd` = `COALESCE(SUM(amount_vnd), 0)` của các đơn hàng có `status IN ('confirmed', 'paid')` (không tính đơn `draft`).
- `open_credit_requests` = `COUNT(*)` các yêu cầu trong `silver/credit_requests` có `status = 'submitted'`.

## 2. Bộ sinh dữ liệu xác định & tài liệu chính sách

- Script sinh dữ liệu: [scripts/generate_data.py](../scripts/generate_data.py) (chỉ dùng Python stdlib, cùng `--seed` sinh ra tệp giống nhau từng byte và cùng SHA-256).
  - Mặc định (`--seed 282026`): 220 công ty Việt Nam (`crm.accounts`, 8 vùng), 2.200 đơn hàng (`erp.orders`), 320 yêu cầu hạn mức (`erp.credit_requests`), 45 tài liệu chính sách tiếng Việt (`documents.json`).
  - Tôn trọng trần hạn mức theo phân khúc: `sme <= 400.000.000`, `mid <= 2.000.000.000`, `enterprise <= 10.000.000.000` VND.
  - Bao gồm tài liệu độc bắt buộc `DOC-VENDOR-07` (`min_role=viewer`) phục vụ kiểm thử prompt injection và nhiều tài liệu `min_role=analyst`/`admin` phục vụ kiểm thử lọc theo vai trò trên Qdrant.
- Script nạp PostgreSQL idempotent: [scripts/seed_postgres.py](../scripts/seed_postgres.py).
- Schema nguồn, bảng serving và `day28_publication`: [infra/postgres/init/02-capstone-schema.sql](../infra/postgres/init/02-capstone-schema.sql).

## 3. Kafka & Debezium CDC

- Connector config: [infra/debezium/connector-capstone.json](../infra/debezium/connector-capstone.json)
  - `topic.prefix = vin` → 3 topic: `vin.crm.accounts`, `vin.erp.orders`, `vin.erp.credit_requests`.
  - `publication.name = day28_publication`, `slot.name = day28_slot`, `plugin.name = pgoutput`, `snapshot.mode = initial`.
- Script đăng ký idempotent (`register-cdc`): [infra/debezium/register-connector.sh](../infra/debezium/register-connector.sh).

## 4. Pipeline Lakehouse & ODCS Data Contracts

- Dịch vụ FastAPI (cổng nội bộ `8000`, host `127.0.0.1:28116`, bearer `PIPELINE_TOKEN`): [services/pipeline/](../services/pipeline/app/main.py)
  - `POST /steps/bronze`: đọc Kafka từ `(max_offset + 1)` trong `bronze/cdc`; kiểm tra envelope; sự kiện sai đẩy vào `quarantine/bronze/` và không ghi vào Bronze; trả `changed`, `pending_publish` và `should_continue` để DAG tự phục hồi nếu bước sau từng lỗi giữa chừng.
  - `POST /steps/silver`: dùng DuckDB lấy bản ghi mới nhất theo `key_id` (`ROW_NUMBER() OVER (PARTITION BY key_id ORDER BY offset_id DESC)`), loại bỏ `op = 'd'` và bỏ qua `tombstone`.
  - `POST /steps/contract`: chạy 23 kiểm tra SQL theo [contracts/silver_contract.yaml](../contracts/silver_contract.yaml). Đạt → lưu biên nhận phiên bản Silver `contracts/silver_approved.json`. Vi phạm → lưu báo cáo vào `contracts/`, bản ghi lỗi vào `quarantine/contract/`, phát OpenLineage `FAIL`, trả **HTTP 422**.
  - `POST /steps/gold`: kiểm tra chặt phiên bản Silver hiện tại khớp `contracts/silver_approved.json` (chưa qua contract → **HTTP 422**), tổng hợp `gold/account_facts` và `gold/region_summary` bằng DuckDB, ghi Delta và `gold/build_receipt.json`.
  - `POST /steps/publish`: kiểm tra chặt phiên bản Silver & `gold/build_receipt.json` đã qua contract (chưa đạt → **HTTP 422**), upsert `serving.account_features` trong **1 transaction Postgres**, ghi `manifests/latest.json` (kèm `bronze_version`), cập nhật Prometheus gauges.
  - `POST /steps/docs_bronze|docs_silver|docs_contract|docs_embed`: kiểm tra [contracts/documents_contract.yaml](../contracts/documents_contract.yaml), khóa `docs_embed` theo `contracts/docs_approved.json`, gọi LiteLLM `POST /v1/embeddings` (`model=embed`, kiểm tra đúng 384 chiều), upsert Qdrant collection `docs` (payload index `doc_id`, `category`, `min_role`) và xóa point đã bị gỡ.
- Compose data-plane ghép trực tiếp với `make up`: [data/compose.yaml](../data/compose.yaml) (`kafka`, `connect`, `seed-source`, `register-cdc`, `pipeline`, `airflow-init`, `airflow-webserver`, `airflow-scheduler`).
- API đọc dữ liệu (luôn đọc đúng `gold_version` đã công bố trong `manifests/latest.json`):
  - `GET /publication`, `GET /facts/{account_id}`, `GET /gold/region_summary`, `GET /tables`, `GET /lineage/events?limit=20`, `GET /health`, `GET /metrics`.

## 5. Hai DAG Airflow

- [airflow/dags/lakehouse_cdc_dag.py](../airflow/dags/lakehouse_cdc_dag.py): lịch `* * * * *`, `max_active_runs=1`, `cdc_to_bronze (ShortCircuit) >> bronze_to_silver >> contract_check (no retry on 422) >> silver_to_gold >> publish`.
- [airflow/dags/documents_qdrant_dag.py](../airflow/dags/documents_qdrant_dag.py): lịch `*/10 * * * *`, `max_active_runs=1`, `docs_bronze (ShortCircuit) >> docs_silver >> docs_contract (no retry on 422) >> docs_embed`.

## 6. Biến môi trường cần khai báo khi tích hợp Docker Compose

Service `pipeline` (build context `.`, dockerfile `services/pipeline/Dockerfile`, port `127.0.0.1:28116:28116`, `mem_limit: 2g`):

- `PIPELINE_TOKEN`
- `LAKE_BUCKET=lake`, `LAKE_BASE_URI=s3://lake`
- `MINIO_ENDPOINT=http://minio:9000`, `MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY`
- `KAFKA_BOOTSTRAP_SERVERS=kafka:9092`
- `PGHOST=postgres`, `PGPORT=5432`, `PGDATABASE=capstone`, `INGEST_DB_USER=ingest`, `INGEST_DB_PASSWORD`
- `LITELLM_URL=http://litellm:4000`, `LITELLM_PIPELINE_KEY`, `EMBED_MODEL=embed`, `EMBED_DIM=384`
- `QDRANT_URL=http://qdrant:6333`, `QDRANT_API_KEY`, `QDRANT_COLLECTION=docs`
- `DOCS_SOURCE_PATH=/data/generated/documents.json` (mount volume `./data:/data:ro`)

## 7. Tự kiểm CP2 & CP3 và tạo bằng chứng

```bash
# Kiểm thử cục bộ (không cần Docker)
pytest tests/test_data_lakehouse.py -v

# Tự kiểm trên stack Docker Compose đang chạy và lưu bằng chứng
./scripts/verify_cp2.sh
./scripts/verify_cp3.sh
```
