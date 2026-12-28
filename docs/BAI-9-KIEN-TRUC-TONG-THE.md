# Bài 9 — Phân Tích & Trực Quan Hóa Kiến Trúc Tổng Thể (`AuctionSystem`)

> Áp dụng chuẩn **Chương 9 — Tổng quan kiến trúc hệ thống dịch vụ phân tán** (`chapter09.pdf`, Mục 9.1 & 9.2) vào **Đề tài 10: Hệ thống Đấu giá Trực tuyến (`AuctionSystem`)**.

---

## 1. Đối chiếu 6 thành phần cơ bản của hệ thống phân tán (Mục 9.1.3)

| # | Thành phần kiến trúc | Ánh xạ trong `AuctionSystem` | Vị trí mạng & Trách nhiệm chính |
|---|---|---|---|
| 1 | **Máy khách (Client)** | `Bidder.Client` (Console App) | Biên ngoài — gửi yêu cầu REST/GraphQL và giữ kết nối thời gian thực SignalR (`WithAutomaticReconnect`). |
| 2 | **Điểm truy cập API (API Entrypoint)** | `Auction.Api` (`:5100`) | Biên ngoài — cổng ngõ tiếp nhận REST (`/auctions`, `/bids`, `/close`), GraphQL (`/graphql`), SignalR Hub (`/hubs/auction`), gắn `X-Correlation-Id`. |
| 3 | **Dịch vụ nội bộ (Internal Services)** | `BidValidation.Service` (`:5201`) | Mạng nội bộ `auction-net` — kiểm tra hợp lệ lượt trả giá qua hợp đồng gRPC HTTP/2 (`bid_validation.proto`), nhận `x-correlation-id` qua metadata. |
| 4 | **Bộ chuyển thông điệp (Message Broker)** | `RabbitMQ` (`:5672`, UI `:15672`) | Mạng nội bộ `auction-net` — lưu tạm bền vững & phân phối sự kiện qua Topic Exchange `auction.events` và Dead-Letter Exchange `auction.dlx`. |
| 5 | **Dịch vụ xử lý nền (Worker Services)** | `Audit.Worker` + `AuctionExpirationWorker` + `AuctionHubEventConsumer` | Chạy nền độc lập — tiêu thụ sự kiện bất đồng bộ (`auction.audit.queue`, `auction.hub.queue`), chốt phiên hết giờ, hỗ trợ Graceful Shutdown. |
| 6 | **Hệ thống lưu trữ (Storage Layer)** | SQLite riêng theo dịch vụ (`auction.db`, `audit.db`) | Cô lập dữ liệu (**Database per Service**) gắn Docker named volumes (`auction-api-data`, `audit-worker-data`), bật `WAL` và chống trùng bằng `EventId PRIMARY KEY`. |

---

## 2. Sơ đồ luồng giao tiếp End-to-End & Gắn nhãn Đồng bộ / Bất đồng bộ (Mục 9.2.1)

```text
[Bidder.Client]
   │  (1) HTTP POST /auctions/{id}/bids [REST — Đồng bộ (đường liền)]
   ▼
[Auction.Api :5100] ──(2) gRPC ValidateBid + CorrelationId [HTTP/2 — Đồng bộ + Retry/Backoff]──► [BidValidation.Service :5201]
   │  (3) Lưu lượt trả giá vào SQLite (auction.db)
   │  (4) AMQP Publish vào Topic Exchange 'auction.events' [Bất đồng bộ (đường đứt nét)]
   ▼
[RabbitMQ Broker] ──(DLX: auction.dlx)──► [auction.hub.dlq / auction.audit.dlq]
   ├──(5a) queue: auction.hub.queue (binding: auction.#) [Bất đồng bộ]
   │        ▼
   │   [AuctionHubEventConsumer] ──(6) SignalR Push (BidAccepted / AuctionEnded) [WebSocket]──► [Bidder.Client]
   └──(5b) queue: auction.audit.queue (binding: auction.#) [Bất đồng bộ]
            ▼
       [Audit.Worker] ──► SQLite (audit.db, INSERT OR IGNORE theo EventId)
```

---

## 3. Bảng ánh xạ 4 MEP — Công nghệ — Điểm lỗi & Cơ chế khôi phục (Bảng 9.1)

| MEP | Chương | Công nghệ & Bộ nối | Vị trí trong `AuctionSystem` | Nếu bộ nối bị đứt / lỗi → Cơ chế khôi phục |
|---|---|---|---|---|
| **Yêu cầu–Phản hồi (Request–Response)** | 2, 4, 5 | REST, GraphQL, gRPC HTTP/2 | Client ↔ `Auction.Api`; `Auction.Api` ↔ `BidValidation.Service` | Timeout có cấu hình (`3s`), Retry có giới hạn với **Exponential Backoff + Jitter** (`GrpcBidValidator`), trả `503`/`504` rõ ràng khi gRPC đích sập. |
| **Hàng đợi bất đồng bộ (Queue-based)** | 6 | RabbitMQ Durable Queue | `auction.audit.queue`, `auction.hub.queue` | Hàng đợi `durable: true` + `Persistent = true` giữ nguyên thông điệp khi worker tắt; lỗi vượt quá 3 lần retry đẩy sang **Dead-Letter Queue** (`auction.audit.dlq`). |
| **Phát hành–Đăng ký (Publish–Subscribe)** | 7 | RabbitMQ Topic Exchange (`auction.events`) | `Auction.Api` phát `auction.bid.accepted`, `auction.ended` cho nhiều consumer | Thêm dịch vụ vệ tinh (gửi email, thống kê) chỉ cần tạo queue bind `auction.#`, không sửa code `Auction.Api`; `Audit.Worker` đảm bảo **Idempotency** bằng `EventId PRIMARY KEY`. |
| **Đẩy thời gian thực (Push/Streaming)** | 3, 7 | SignalR (`/hubs/auction`) | Đẩy `BidAccepted`, `AuctionEnded` theo Group `auction:{id}` | Client bật `WithAutomaticReconnect()` + tự `JoinAuction` lại nhóm sau khi reconnect; có thể gọi REST `GET /auctions/{id}` đồng bộ lại trạng thái chuẩn từ SQLite. |

---

## 4. Thuyết minh 4 nguyên tắc thiết kế & Đánh đổi Định lý CAP (Mục 9.1.4)

1. **Tách rời lỏng (Loose Coupling):** `Auction.Api` không ghi trực tiếp vào `audit.db` và không gọi trực tiếp các dịch vụ vệ tinh sau khi đặt giá thành công — nó chỉ phát sự kiện lên Topic Exchange `auction.events`. Khi `Audit.Worker` tạm dừng, người dùng vẫn đấu giá bình thường.
2. **Mở rộng độc lập (Independent Scalability):** Các tiến trình được đóng gói thành Docker container riêng biệt (`auction-api`, `bid-validation`, `audit-worker`, `rabbitmq`). Khi lượng kiểm toán hoặc xử lý sự kiện tăng cao, có thể nhân bản riêng `audit-worker` mà không cần nhân bản toàn bộ `auction-api`.
3. **Thiết kế kháng lỗi (Design for Failure):** Tích hợp xuyên suốt các kỹ thuật Bài 8: `CorrelationId` xuyên tầng HTTP → gRPC → RabbitMQ, Timeout + Retry Exponential Backoff + Jitter ở `GrpcBidValidator`, `AutomaticRecoveryEnabled` cho RabbitMQ, **Dead-Letter Queue (DLQ)** cách ly tin hỏng, fallback SignalR khi RabbitMQ tạm dừng và **Graceful Shutdown** cho `Audit.Worker`.
4. **Định lý CAP (Thiết kế lai CP + AP trong `AuctionSystem`):**
   - Trong mạng phân tán, **P (Partition Tolerance)** là bắt buộc.
   - **Luồng đặt giá lõi chọn hướng CP (Nhất quán mạnh):** `Auction.Api` gọi đồng bộ `BidValidation.Service` (gRPC) và cập nhật `auction.db` có khóa đồng bộ — thà trả lỗi `503 ServiceUnavailable` khi dịch vụ kiểm tra giá ngừng hoạt động chứ tuyệt đối không chấp nhận 2 lượt trả giá sai bước giá hoặc ghi đè sai giá cao nhất.
   - **Luồng ghi Audit & thông báo chọn hướng AP (Khả dụng cao, nhất quán cuối cùng):** Sự kiện `BidAcceptedEvent` / `AuctionEndedEvent` được truyền bất đồng bộ qua RabbitMQ tới `Audit.Worker` và `AuctionHubEventConsumer`; chấp nhận độ trễ vài trăm mili-giây đến vài giây để dữ liệu `audit.db` khớp hoàn toàn.

---

## 5. Thảo luận 4 kịch bản thay đổi kiến trúc (Mục 9.2.2)

| Kịch bản | Thành phần ảnh hưởng | Phản ứng kiến trúc & Đánh đổi |
|---|---|---|
| **1. Phiên đấu giá sôi động gấp 10 lần phút chót** | `Auction.Api`, `BidValidation.Service`, `RabbitMQ`, `Audit.Worker` | Tách ghi nhật ký kiểm toán sang RabbitMQ giúp `Auction.Api` giải phóng luồng nhanh; có thể chạy thêm replica `BidValidation.Service` và `Audit.Worker` (đánh đổi: SQLite ghi đồng thời giới hạn → ở quy mô sản xuất nên nâng `auction.db` sang PostgreSQL). |
| **2. `Audit.Worker` tạm dừng hoặc gặp sự cố** | `RabbitMQ`, `Audit.Worker` | Các sự kiện đấu giá vẫn nằm bền vững trong `auction.audit.queue`; khi `Audit.Worker` khởi động lại sẽ xử lý bù toàn bộ, không trùng lặp nhờ `INSERT OR IGNORE`. |
| **3. `Bidder.Client` mất kết nối mạng / SignalR** | `Bidder.Client`, `Auction.Api` | SignalR chỉ là kênh đẩy thuận tiện (không tự phát lại toàn bộ tin đã lỡ khi offline); sau khi tự reconnect và vào lại nhóm, Client gọi `GET /auctions/{id}` và `GET /auctions/{id}/bids` để đồng bộ trạng thái chuẩn từ CSDL. |
| **4. Thêm dịch vụ mới (ví dụ gửi Email báo thắng đấu giá)** | `RabbitMQ` (`auction.events`), `Notification.Worker` (mới) | Tạo consumer mới tạo queue riêng bind vào `auction.events` với routing key `auction.ended` — **không sửa một dòng code nào** của `Auction.Api` hay `Audit.Worker`. |
