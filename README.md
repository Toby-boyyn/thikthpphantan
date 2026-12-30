# Đề tài 10 — Hệ thống Đấu giá Trực tuyến (`AuctionSystem`)
Họ tên : Nguyễn Văn Hoàng 
Mã sinh viên: DTC245200249
Lớp : CNTT K23A
> Học phần: **Phát triển ứng dụng phân tán** (.NET 10 / C#).
> Tuân thủ [HUONG-DAN-CHUNG.md](../HUONG-DAN-CHUNG.md) và [10-he-thong-dau-gia-truc-tuyen.md](../10-he-thong-dau-gia-truc-tuyen.md).
> **Tiến độ hiện tại:** Hoàn thiện đầy đủ **Bài 1 → Bài 9** (RESTful API + SQLite + SignalR + GraphQL + gRPC HTTP/2 + Retry Exponential Backoff/Jitter + RabbitMQ Topic Pub/Sub + Retry & Dead-Letter Queue + Idempotent Audit Worker + Graceful Shutdown + CorrelationId + Health Check + Docker Compose + Phân tích Kiến trúc tổng thể & Định lý CAP).
> Xem tài liệu phân tích kiến trúc tổng thể Bài 9 tại: [docs/BAI-9-KIEN-TRUC-TONG-THE.md](docs/BAI-9-KIEN-TRUC-TONG-THE.md).

---

## 1. Kiến trúc hệ thống (Hoàn chỉnh Bài 1 → Bài 8)

```text
Bidder.Client (REST HttpClient + GraphQL + SignalR HubConnection)
       |  REST (/auctions), GraphQL (/graphql)         ^ SignalR (/hubs/auction)
       v                                               |
  Auction.Api (:5100)  ----(gRPC HTTP/2 + CorrId)----> BidValidation.Service (:5201)
       |  SQLite (/data/auction.db)
       |  AuctionExpirationWorker (BackgroundService chốt phiên hết giờ)
       |  Publish Topic Exchange: auction.events (routingKey: auction.bid.accepted / auction.ended)
       v
  RabbitMQ (:5672 / UI :15672)  [Topic Exchange: auction.events | DLX: auction.dlx]
       |                                               |
       | queue: auction.hub.queue (DLQ: auction.hub.dlq)| queue: auction.audit.queue (DLQ: auction.audit.dlq)
       v                                               v
  AuctionHubEventConsumer (SignalR Push)          Audit.Worker (Idempotent Consumer)
                                                       |
                                                       v
                                                  SQLite (/data/audit.db)
```

---

## 2. Cấu trúc Solution (`AuctionSystem.slnx`)

| Project | Vai trò | Công nghệ & Bài học |
| :--- | :--- | :--- |
| `src/Auction.Api` | Minimal API (`POST/GET /auctions`, `POST/GET /auctions/{id}/bids`, `POST /auctions/{id}/close`, `POST /graphql`, `GET /health`), `AuctionHub` (SignalR), `GrpcBidValidator`, `RabbitMqPublisher` (Topic Exchange), `AuctionHubEventConsumer` (Subscriber 1 nhận từ RabbitMQ đẩy SignalR + Retry/DLQ), `AuctionExpirationWorker`, SQLite (`auction.db`), `CorrelationIdMiddleware`, `Dockerfile` | Bài 2, 3, 4, 5, 6, 7, 8 |
| `src/BidValidation.Service` | Dịch vụ gRPC HTTP/2 độc lập kiểm tra lượt trả giá (`protos/bid_validation.proto`), đọc `x-correlation-id` từ gRPC metadata, `/health`, `Dockerfile` | Bài 5, 8 |
| `src/Auction.Contracts` | Hợp đồng thông điệp dùng chung (`ExchangeNames`, `RoutingKeys`, `QueueNames`, `EventTypes`, `BidAcceptedEvent`, `AuctionEndedEvent`) | Bài 6, 7 |
| `src/Audit.Worker` | Subscriber 2 lắng nghe `auction.audit.queue` (bind `auction.events` / `auction.#`), retry kết nối & xử lý lỗi, Dead-Letter Queue (`auction.audit.dlq`), lưu bền vững & khử trùng lặp `EventId` bằng SQLite (`audit.db`), `Dockerfile` | Bài 6, 7, 8 |
| `src/Bidder.Client` | Console client có menu tương tác + `--demo` kiểm thử REST, SignalR (`WithAutomaticReconnect` & tự vào lại nhóm) và GraphQL | Bài 2, 3, 4 |

---

## 3. Cấu hình tách khỏi mã nguồn (Environment / `appsettings.json`)

| Thành phần | Biến môi trường / Khóa cấu hình | Mặc định (Local) | Trong Docker Compose |
| :--- | :--- | :--- | :--- |
| `Auction.Api` | `ASPNETCORE_URLS` | `http://localhost:5100` | `http://+:5100` |
| `Auction.Api` | `ConnectionStrings__AuctionDb` | `Data Source=auction.db` | `Data Source=/data/auction.db` |
| `Auction.Api` | `Services__BidValidationUrl` | `http://localhost:5201` | `http://bid-validation:5201` |
| `Auction.Api` | `Services__BidValidationTimeoutSeconds` | `3` | `3` |
| `Auction.Api` | `Services__BidValidationMaxRetries` | `2` | `2` |
| `Auction.Api` | `RabbitMQ__HostName`, `Port`, `UserName`, `Password` | `localhost`, `5672`, `guest`, `guest` | `rabbitmq`, `5672`, `guest`, `guest` |
| `BidValidation.Service` | `ASPNETCORE_URLS` | `http://localhost:5201` | `http://+:5201` |
| `Audit.Worker` | `ConnectionStrings__AuditDb` | `Data Source=audit.db` | `Data Source=/data/audit.db` |
| `Audit.Worker` | `RabbitMQ__HostName`, `Port`, `UserName`, `Password` | `localhost`, `5672`, `guest`, `guest` | `rabbitmq`, `5672`, `guest`, `guest` |
| `Bidder.Client` | `AUCTION_API_URL` (hoặc đối số dòng lệnh) | `http://localhost:5100` | `http://localhost:5100` |

---

## 4. Hướng dẫn build & chạy hệ thống

### Cách 1: Chạy toàn bộ hệ thống bằng Docker Compose (Khuyến nghị — Bài 8)
```powershell
# Khởi chạy đồng thời rabbitmq, bid-validation, auction-api, audit-worker
docker compose up --build -d

# Kiểm tra trạng thái container và healthcheck
docker compose ps

# Theo dõi log đa dịch vụ theo thời gian thực
docker compose logs -f auction-api bid-validation audit-worker

# Chạy Bidder.Client kiểm thử end-to-end (chế độ demo tự động hoặc bỏ --demo để mở menu)
dotnet run --project src/Bidder.Client -- http://localhost:5100 --demo

# Dừng hệ thống (giữ dữ liệu volume SQLite & RabbitMQ)
docker compose down
```
- **Auction API Health:** `http://localhost:5100/health`
- **RabbitMQ Management UI:** `http://localhost:15672` (`guest` / `guest`) — kiểm tra exchange `auction.events`, `auction.dlx` và các queue `auction.hub.queue`, `auction.audit.queue`, `auction.hub.dlq`, `auction.audit.dlq`.

### Cách 2: Chạy Local (không dùng Docker cho các service .NET)
```powershell
# Build toàn bộ solution
dotnet build AuctionSystem.slnx

# Cửa sổ 0 (RabbitMQ):
docker run --name auction-rabbitmq --rm -p 5672:5672 -p 15672:15672 rabbitmq:3-management

# Cửa sổ 1 (gRPC Bid Validation Service):
dotnet run --project src/BidValidation.Service --urls http://localhost:5201

# Cửa sổ 2 (Audit Worker - RabbitMQ Subscriber):
dotnet run --project src/Audit.Worker

# Cửa sổ 3 (Auction API + SignalR Consumer + GraphQL + BackgroundService):
dotnet run --project src/Auction.Api --urls http://localhost:5100

# Cửa sổ 4 (Bidder Client):
dotnet run --project src/Bidder.Client -- http://localhost:5100 --demo
```

---

## 5. Kịch bản kiểm thử chịu lỗi & phục hồi (`HUONG-DAN-CHUNG.md`)
1. **Dừng `bid-validation` (`docker compose stop bid-validation`):** `POST /auctions/{id}/bids` trả `503 ServiceUnavailable` (`VALIDATION_UNAVAILABLE`), trong khi `GET /auctions`, `GET /health`, `POST /graphql` vẫn hoạt động; bật lại (`docker compose start bid-validation`) thì đặt giá hoạt động lại ngay.
2. **Dừng `rabbitmq` tạm thời (`docker compose stop rabbitmq`):** `Auction.Api` ghi log cảnh báo và tự fallback đẩy trực tiếp qua SignalR để client vẫn nhận cập nhật realtime; `AuctionHubEventConsumer` và `Audit.Worker` tự động khôi phục kết nối (`AutomaticRecoveryEnabled = true`) khi `rabbitmq` chạy lại.
3. **Dừng `audit-worker` tạm thời (`docker compose stop audit-worker`):** Các sự kiện đấu giá vẫn được RabbitMQ lưu bền vững trong durable queue `auction.audit.queue`; khi bật lại `audit-worker`, toàn bộ sự kiện tồn đọng sẽ được xử lý bù đầy đủ vào SQLite.
4. **Chống xử lý trùng & Dead-Letter Queue (`Idempotent Consumer` + `DLQ`):** `Audit.Worker` dùng `EventId PRIMARY KEY` (`INSERT OR IGNORE`) chống ghi trùng; các thông điệp lỗi định dạng hoặc vượt quá 3 lần retry được `NACK(requeue: false)` chuyển sang `auction.audit.dlq` / `auction.hub.dlq` thay vì gây lặp vô hạn.
5. **Bền vững dữ liệu khi khởi động lại container:** SQLite của `auction-api` (`/data/auction.db`) và `audit-worker` (`/data/audit.db`) được gắn Docker named volumes (`auction-api-data`, `audit-worker-data`) nên dữ liệu còn nguyên sau khi restart.
