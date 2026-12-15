# Báo cáo Capstone Day 28 · Trợ lý dữ liệu nội bộ

## 1. Tổng quan

Dữ liệu mẫu CRM/ERP ở PostgreSQL được Debezium đọc từ WAL và phát sang Kafka. Airflow điều phối pipeline Delta trên MinIO qua Bronze, Silver, kiểm contract, Gold và publish. Qdrant lưu các tài liệu chính sách cùng quyền truy cập. Agent API gọi mô hình qua LiteLLM, dùng MCP để đọc dữ liệu và chỉ gửi yêu cầu nâng hạn mức từ hội thoại sau khi có quyết định duyệt. Prometheus, Grafana và Langfuse hỗ trợ truy vết. [Sơ đồ hệ thống](../assets/diagrams/overview.png)

So với đề, MinIO và client `mc` được build từ tag Go đã ghim. Embedding MiniLM chạy với context 128 token theo metadata của model. Nhóm chọn tính doanh thu xác nhận từ đơn `confirmed` và `paid`.

## 2. Môi trường chạy

Máy Huy dùng Windows 11 x86-64, 16 luồng CPU và 15,3 GiB RAM khả dụng cho hệ điều hành. Docker Desktop Linux x86-64 báo 16 CPU và 7.960.653.824 byte RAM (~7,4 GiB) khi kiểm tra ban đầu. Compose cấu hình sandbox `runc`; kết quả probe đi cùng bằng chứng CP5 khi chạy.

## 3. Service và RAM

Danh sách service và giới hạn nằm trong Compose. `make verify` ghi trạng thái và RAM từng container vào `evidence/cp7-stack.json` khi hoàn tất. Các tác vụ bootstrap chạy một lần và thoát mã 0.

## 4. Kiểm thử

Bộ kiểm thử gọi Agent API với JWT thật và kiểm độc lập theo SQL hoặc API dữ liệu. Mỗi lượt ghi kết quả từng case, mã lượt, thời gian và tình trạng trace vào `evidence/test-<run_id>.json`. Kiểm thử chấp nhận toàn phần chỉ được xác nhận khi có đủ log thật.

## 5. Dữ liệu và lineage

Bộ sinh seed 28 cho 200 khách, 2.000 đơn, 300 yêu cầu hạn mức và 44 tài liệu. Cùng seed giữ nguyên checksum. CP2 ghi thông tin connector và topic. CP3 kiểm replay, trần hạn mức, Gold giữ nguyên khi contract lỗi, publish lại khi sửa và loại bỏ dữ liệu xóa.

## 6. Phân quyền và an toàn

Backend và MCP tự xác minh JWT. Viewer không được đọc ERP, gọi A2A hay tạo yêu cầu hạn mức. Checkpoint theo danh tính và thread. Duyệt người xảy ra ở bước riêng; khóa idempotency gắn với ý định trong hội thoại. MCP actions là điểm gọi trực tiếp dành cho kiểm thử lab, yêu cầu token analyst/admin. Tài liệu độc lập với chỉ thị chạy agent; sandbox thử tính toán và kiểm tra chặn mạng. Runner cần Docker socket nên quyền điều khiển daemon là rủi ro còn lại nếu runner bị chiếm.

## 7. Quan sát

Prometheus khai báo 10 target, recording rules tỷ lệ chat thành công và P95, alert nhịp Bronze và scrape. Grafana provision 14 panel. Langfuse nhận trace `agent-chat`, span theo công cụ và trace của LiteLLM. `make verify` kiểm việc kích hoạt và phục hồi alert `ScrapeDown` bằng cách tạm dừng rồi bật lại pipeline.

## 8. Chi phí LLM

Mô hình cấu hình là Gemini 3.5 Flash-Lite qua LiteLLM. Chi phí dự án cần đối chiếu số đo proxy với tier/quota của dự án AI Studio. [Giá Gemini 3.5 Flash-Lite](https://aistudio.google.com/docs/pricing#gemini-3.5-flash-lite)

## 9. Lỗi thực tế và cách xử lý

| Triệu chứng | Nguyên nhân và xử lý |
|---|---|
| Docker CLI chưa truy cập được daemon | Docker Desktop Linux engine chưa chạy. Khởi động Desktop rồi kiểm tra `docker info`. |
| Kéo MinIO từ Quay trả 401 | Registry từ chối tag image đã chọn. Build server và client từ các tag nguồn được ghim. |
| vLLM thoát trong bước cấu hình model | Mức 512 token vượt giới hạn 128 của package Sentence Transformers. Chỉnh context về 128. |
| Script khởi tạo in tiếng Việt bị `UnicodeEncodeError` | PowerShell chuyển đầu ra qua code page 1252. Script đặt UTF-8 cho luồng xuất trên Windows. |
| Lấy số đo RAM bị lỗi tùy chọn CLI | `docker stats` yêu cầu danh sách container. Lấy ID từ Compose rồi truyền danh sách này cho lệnh đo. |

## 10. Hạn chế và mục cần xác nhận

Cần đối chiếu các checkpoint và các lượt chạy thực tế trong `evidence/` trước khi chốt kết quả hoặc chi phí. Bộ biến thể ẩn thuộc môi trường chấm. gVisor và nối trace xuyên LiteLLM theo `traceparent` nằm ngoài cấu hình hiện tại.

## 11. Đóng góp

- Phạm Hồng Khánh Huy · 2A202603588 · Hạ tầng, LiteLLM, observability, công cụ tích hợp và báo cáo.
- Trần Hoàng Phát · 2A202603536 · Dữ liệu, CDC, Airflow, lakehouse và lập chỉ mục tài liệu.
- Nguyễn Tiến Cường · 2A202603425 · Agent API, JWT/RBAC, MCP, A2A và sandbox.

Đối chiếu phần đóng góp sau khi các PR cá nhân được review. [Phân công trong repo](../TEAM.md)
