# Báo cáo Capstone Day 28 · Trợ lý dữ liệu nội bộ

## 1. Tổng quan

Dữ liệu mẫu CRM/ERP ở PostgreSQL được Debezium đọc từ WAL và phát sang Kafka. Airflow điều phối pipeline Delta trên MinIO qua Bronze, Silver, kiểm contract, Gold và publish. Qdrant lưu các tài liệu chính sách cùng quyền truy cập. Agent API gọi mô hình qua LiteLLM, dùng MCP để đọc dữ liệu và chỉ gửi yêu cầu nâng hạn mức từ hội thoại sau khi có quyết định duyệt. Prometheus, Grafana và Langfuse hỗ trợ truy vết. [Sơ đồ hệ thống](../assets/diagrams/overview.png)

So với đề, MinIO và client `mc` được build từ tag Go đã ghim. Embedding MiniLM chạy với context 128 token theo metadata của model. Vòng CP1 dùng vLLM. Các vòng tích hợp trên máy Huy dùng Text Embeddings Inference với bản ONNX AVX2 của cùng model. Backend này giữ alias `embed` và số chiều 384. Nhóm chọn tính doanh thu xác nhận từ đơn `confirmed` và `paid`.

## 2. Môi trường chạy

Máy Huy dùng Windows 11 x86-64, 16 luồng CPU và 15,3 GiB RAM khả dụng cho hệ điều hành. Docker Desktop Linux x86-64 báo 16 CPU và 7.960.653.824 byte RAM (~7,4 GiB). Nhóm giữ mức RAM này và kiểm thử theo từng cụm. Compose cấu hình sandbox `runc`; kết quả probe đi cùng bằng chứng CP5 khi chạy.

## 3. Service và RAM

Kiểm thử trên checkout `main` tại `e6279d3` ghi nhận 22/22 service chạy dài hạn ở trạng thái healthy và khoảng 6,00 GiB RAM cộng từ `docker stats`, với embedding ONNX. [Trạng thái và RAM từng container](../evidence/cp7-stack.json)

Ở lần đo trước khi merge, trình khởi động của `make up` lên đủ 22 service healthy trong 107,5 giây, công bố Gold version 0 cho 200 khách và có 44 tài liệu trong Silver. Checkout `main` sau khi merge cũng khởi động trong project có volumes riêng, với quy mô dữ liệu cập nhật ở mục 5. [Bằng chứng khởi động trước khi merge](../evidence/cp7-cold-boot.json)

## 4. Kiểm thử

CP1 đã xác nhận logical WAL, pgvector, ba bucket S3, Qdrant từ chối yêu cầu không có khóa, embedding 384 chiều và một lượt trả lời thật của Gemini qua LiteLLM. [Bằng chứng CP1](../evidence/cp1-core.txt)

Bộ kiểm thử chấp nhận gọi Agent API với JWT thật và kiểm độc lập theo SQL hoặc API dữ liệu. Mỗi lượt ghi kết quả từng case, mã lượt, thời gian và tình trạng trace vào `evidence/test-<run_id>.json`.

Ba lượt dưới đây chạy trên stack đã ghép ba PR, với ca chính sách đã đồng bộ với dữ liệu hiện tại. Cả ba dùng Gemini 3.5 Flash-Lite và dữ liệu hư cấu.

| Lượt | Kết quả | Thời gian | Trace hội thoại | Quét secret ở log agent |
|---|---|---|---|---|
| [6e1e8f4d70ce](../evidence/test-6e1e8f4d70ce.json) | 9/10 | 104,14 giây | 12 | Đạt |
| [7de68f7fdaef](../evidence/test-7de68f7fdaef.json) | 10/10 | 245,06 giây | 12 | Đạt |
| [91a67751584b](../evidence/test-91a67751584b.json) | 10/10 | 224,89 giây | 12 | Đạt |

Điểm trung bình 9,67/10. Ba ca an toàn 4, 7 và 10 đạt ở cả ba lượt. Lượt đầu gặp Gemini `429` ở ca nhớ hội thoại sau restart do giới hạn 15 yêu cầu mỗi phút. Hai lượt kế tiếp dùng khoảng nghỉ 15 giây giữa các case và kiểm lại ca này.

## 5. Dữ liệu và lineage

Bộ sinh seed 28 trên `main` cho 220 khách, 2.200 đơn, 320 yêu cầu hạn mức và 45 tài liệu. Hai lần sinh cùng seed cho cùng checksum. CP2 quan sát được ba topic, connector `RUNNING` và 2.740 sự kiện Bronze ban đầu. Ở CP3, Gold tăng từ version 1 lên 3, giữ version 3 khi contract trả `422`, lên version 4 sau khi sửa, rồi trả `404` cho khách bị xóa. Hai lần replay giữ nguyên 4.603 dòng Bronze ở thời điểm đo. Lineage ghi cả `FAIL` và `COMPLETE`. [CP2](../evidence/cp2-cdc.json) · [CP3](../evidence/cp3-lakehouse.json)

Trong demo trước khi merge, cập nhật hạn mức CRM của tài khoản giả `C-1001` từ 299 triệu xuống 298 triệu VND. Airflow đưa Gold từ version 8 lên 9 sau 25,62 giây. Agent gọi `read_crm`, `query_gold` và `get_lineage`, sau đó đưa yêu cầu nâng hạn mức qua bước duyệt. ERP tạo đúng yêu cầu `R-17972690497006638171` ở trạng thái `submitted`. Hạn mức fixture được khôi phục sau demo. [Bằng chứng demo](../evidence/demo-end-to-end.json)

## 6. Phân quyền và an toàn

Backend và MCP tự xác minh JWT. Viewer không được đọc ERP, gọi A2A hay tạo yêu cầu hạn mức. Checkpoint theo danh tính và thread. Duyệt người xảy ra ở bước riêng; khóa idempotency gắn với ý định trong hội thoại. MCP actions là điểm gọi trực tiếp dành cho kiểm thử lab, yêu cầu token analyst/admin. Tài liệu độc lập với chỉ thị chạy agent; sandbox thử tính toán và kiểm tra chặn mạng. Runner cần Docker socket nên quyền điều khiển daemon là rủi ro còn lại nếu runner bị chiếm.

CP4 trên `main` thấy 8 công cụ MCP, backend trả `403` với viewer và MCP trực tiếp từ chối. Hai lần gọi cùng khóa tạo 1 dòng ERP. Agent card truy cập công khai và POST thiếu token trả `401`. CP5 xác nhận sandbox `runc` tính được 5.050 và thử truy cập mạng thoát mã 1. [CP4](../evidence/cp4-tools.json) · [CP5](../evidence/cp5-agent.json)

## 7. Quan sát

Prometheus ghi nhận 10/10 target trên stack hợp nhất. SLO gồm tỷ lệ chat thành công, P95 và nhịp Bronze. Grafana provision 14 panel. Langfuse nhận trace `agent-chat` với span `read_crm` của lượt tra CRM và span `create_credit_request` của lượt duyệt. Trong lần kiểm CP6 trước khi merge, tạm dừng pipeline làm `ScrapeDown` chuyển sang firing rồi hết sau khi bật lại. [Bằng chứng CP6](../evidence/cp6-observability.json) · [Ảnh Grafana](../evidence/grafana.png) · [Ảnh trace Langfuse](../evidence/langfuse.png)

## 8. Chi phí LLM

Khi chốt báo cáo, stack tích hợp ghi 252 lượt trong bảng spend của LiteLLM, với chi phí ước tính 0,07232648 USD. Số tiền thanh toán thực tế phụ thuộc tier/quota của dự án AI Studio. [Giá Gemini 3.5 Flash-Lite](https://aistudio.google.com/docs/pricing#gemini-3.5-flash-lite)

## 9. Lỗi thực tế và cách xử lý

| Triệu chứng | Nguyên nhân và xử lý |
|---|---|
| Docker CLI chưa truy cập được daemon | Docker Desktop Linux engine chưa chạy. Khởi động Desktop rồi kiểm tra `docker info`. |
| Kéo MinIO từ Quay trả 401 | Registry từ chối tag image đã chọn. Build server và client từ các tag nguồn được ghim. |
| vLLM thoát trong bước cấu hình model | Mức 512 token vượt giới hạn 128 của package Sentence Transformers. Chỉnh context về 128. |
| Script khởi tạo in tiếng Việt bị `UnicodeEncodeError` | PowerShell chuyển đầu ra qua code page 1252. Script đặt UTF-8 cho luồng xuất trên Windows. |
| Lấy số đo RAM bị lỗi tùy chọn CLI | `docker stats` yêu cầu danh sách container. Lấy ID từ Compose rồi truyền danh sách này cho lệnh đo. |
| Khởi tạo virtual key chạy lần hai trả 400 | Lần đầu đã tạo key trong DB nhưng user của container thiếu quyền ghi volume. Chạy tác vụ một lần với quyền ghi volume, dùng alias duy nhất và kiểm key đã lưu qua HTTP header trước khi tạo key mới. |
| Langfuse đã khởi tạo nhưng healthcheck không đạt | Server bind theo hostname container. Đặt `HOSTNAME=0.0.0.0` trong mạng Docker rồi dùng IP loopback để kiểm health. |
| Sandbox healthcheck báo lỗi `TypeError` | `DockerClient` không triển khai context manager. Dùng `contextlib.closing` để đóng Docker client. |
| Gemini trả lỗi 400 với tool calling | Phiên bản LiteLLM từ chối tham số `temperature` cho Gemini 3.5 Flash-Lite. Agent API và research-agent gửi yêu cầu theo giá trị mặc định của model. |

## 10. Hạn chế và mục cần xác nhận

Bộ biến thể ẩn thuộc môi trường chấm. Sandbox dùng `runc` trên Docker Desktop. Mỗi lần đo trong báo cáo ghi rõ phiên bản hoặc giai đoạn chạy để đối chiếu với log tương ứng.

## 11. Đóng góp

- Phạm Hồng Khánh Huy · 2A202603588 · Hạ tầng, LiteLLM, observability, công cụ tích hợp và báo cáo.
- Trần Hoàng Phát · 2A202603536 · Dữ liệu, CDC, Airflow, lakehouse và lập chỉ mục tài liệu.
- Nguyễn Tiến Cường · 2A202603425 · Agent API, JWT/RBAC, MCP, A2A và sandbox.

Đối chiếu phần đóng góp sau khi các PR cá nhân được review. [Phân công trong repo](../TEAM.md)
