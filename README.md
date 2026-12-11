# Đề tài 10 — Hệ thống Đấu giá Trực tuyến (`AuctionSystem`)

> Học phần: **Phát triển ứng dụng phân tán** (.NET 10 / C#).
> Tuân thủ [HUONG-DAN-CHUNG.md](../HUONG-DAN-CHUNG.md) và [10-he-thong-dau-gia-truc-tuyen.md](../10-he-thong-dau-gia-truc-tuyen.md).
> **Tiến độ hiện tại:** Hoàn thiện từ **Bài 1 → hết Bài 6** (RESTful API + SQLite + SignalR + GraphQL + gRPC + RabbitMQ + Audit Worker + BackgroundService + CorrelationId + Health Check).

---

## 1. Kiến trúc hệ thống (Tiến độ Bài 1 → Bài 6)

```text
Bidder.Client (REST HttpClient + GraphQL + SignalR HubConnection)
       |  REST (/auctions), GraphQL (/graphql)      ^ SignalR (/hubs/auction)
       v                                            |
  Auction.Api (:5100)  ----(gRPC HTTP/2 + CorrId)---->  BidValidation.Service (:5201)
       |  SQLite (auction.db)
       |  BackgroundService (tự chốt phiên hết giờ)
       |  RabbitMQ BasicPublishAsync (durable, Persistent=true)
       v
  RabbitMQ (:5672 / UI :15672)  [queue: auction.audit.queue]
       |  BasicConsumeAsync (autoAck=false, ACK/NACK thủ công)
       v
  Audit.Worker  --->  SQLite (audit.db, EventId PRIMARY KEY - Idempotent Consumer)
```

---

## 2. Cấu trúc Solution (`AuctionSystem.slnx`)

| Project | Vai trò | Công nghệ & Bài học |
| :--- | :--- | :--- |
| `src/Auction.Api` | Minimal API (`POST/GET /auctions`, `POST/GET /auctions/{id}/bids`, `POST /auctions/{id}/close`, `POST /graphql`, `GET /health`), `AuctionHub` (SignalR), `GrpcBidValidator`, `RabbitMqPublisher`, `AuctionExpirationWorker`, lưu trữ SQLite (`auction.db`), `CorrelationIdMiddleware` | Bài 2, 3, 4, 5, 6 |
| `src/BidValidation.Service` | Dịch vụ gRPC HTTP/2 độc lập kiểm tra lượt trả giá (`protos/bid_validation.proto`), đọc `x-correlation-id` từ gRPC metadata | Bài 5 |
| `src/Auction.Contracts` | Hợp đồng thông điệp dùng chung (`QueueNames`, `EventTypes`, `BidAcceptedEvent`, `AuctionEndedEvent`) | Bài 6 |
| `src/Audit.Worker` | Worker nền lắng nghe `auction.audit.queue`, tự retry kết nối khi broker bật sau, `ACK/NACK` thủ công, lưu bền vững và khử trùng lặp `EventId` bằng SQLite (`audit.db`) | Bài 6 |
| `src/Bidder.Client` | Console client có menu tương tác + `--demo` kiểm thử REST, SignalR (có `WithAutomaticReconnect` & tự vào lại nhóm) và GraphQL | Bài 2, 3, 4 |

---

## 3. Cấu hình tách khỏi mã nguồn (Environment / `appsettings.json`)

| Thành phần | Biến môi trường / Khóa cấu hình | Mặc định |
| :--- | :--- | :--- |
| `Auction.Api` | `Urls` / `ASPNETCORE_URLS` | `http://localhost:5100` |
| `Auction.Api` | `ConnectionStrings__AuctionDb` | `Data Source=auction.db` |
| `Auction.Api` | `Services__BidValidationUrl` | `http://localhost:5201` |
| `Auction.Api` | `Services__BidValidationTimeoutSeconds` | `3` |
| `Auction.Api` | `RabbitMQ__HostName`, `RabbitMQ__Port`, `RabbitMQ__UserName`, `RabbitMQ__Password` | `localhost`, `5672`, `guest`, `guest` |
| `BidValidation.Service` | `Urls` / `ASPNETCORE_URLS` | `http://localhost:5201` |
| `Audit.Worker` | `ConnectionStrings__AuditDb` | `Data Source=audit.db` |
| `Audit.Worker` | `RabbitMQ__HostName`, `RabbitMQ__Port`, `RabbitMQ__UserName`, `RabbitMQ__Password` | `localhost`, `5672`, `guest`, `guest` |
| `Bidder.Client` | `AUCTION_API_URL` (hoặc đối số dòng lệnh) | `http://localhost:5100` |

---

## 4. Hướng dẫn build & chạy hệ thống

### Build toàn bộ solution
```powershell
dotnet build AuctionSystem.slnx
```

### Chạy 4 tiến trình độc lập (4 cửa sổ PowerShell)
```powershell
# Cửa sổ 0 (RabbitMQ bằng Docker):
docker run --name auction-rabbitmq --rm -p 5672:5672 -p 15672:15672 rabbitmq:3-management

# Cửa sổ 1 (gRPC Bid Validation Service):
dotnet run --project src/BidValidation.Service --urls http://localhost:5201

# Cửa sổ 2 (Audit Worker - RabbitMQ Consumer):
dotnet run --project src/Audit.Worker

# Cửa sổ 3 (Auction API + SignalR + GraphQL + BackgroundService):
dotnet run --project src/Auction.Api --urls http://localhost:5100

# Cửa sổ 4 (Bidder Client - demo tự động hoặc bỏ --demo để dùng menu tương tác):
dotnet run --project src/Bidder.Client -- http://localhost:5100 --demo
```

---

## 5. Kịch bản kiểm thử chịu lỗi & phục hồi (`HUONG-DAN-CHUNG.md`)
1. **Dừng `BidValidation.Service`:** `POST /auctions/{id}/bids` trả `503 ServiceUnavailable` (`VALIDATION_UNAVAILABLE`), các endpoint `GET /auctions`, `GET /health`, `POST /graphql` vẫn chạy bình thường; bật lại gRPC service thì đặt giá hoạt động lại ngay.
2. **Dừng RabbitMQ tạm thời:** `Auction.Api` ghi log cảnh báo nhưng vẫn tiếp nhận REST/SignalR bình thường (`auditQueued: false`); `Audit.Worker` tự thử kết nối lại (`AutomaticRecoveryEnabled = true` & retry lúc khởi động).
3. **Khởi động lại `Auction.Api`:** Toàn bộ phiên đấu giá và lượt trả giá vẫn còn nguyên trong SQLite (`auction.db`).
4. **Chống xử lý trùng (`Idempotent Consumer`):** `Audit.Worker` dùng `EventId PRIMARY KEY` (`INSERT OR IGNORE`) nên dù thông điệp bị giao lại theo mô hình *at-least-once* cũng không bị ghi trùng.

---

## 6. Lộ trình bổ sung các tuần tiếp theo (Bài 7 – Bài 8)
- **Tuần Bài 7 (Pub/Sub & Event-Driven):** Đổi sang **Fanout/Topic Exchange (`auction.events`)** trên RabbitMQ để phân phối đồng thời sang 2 queue độc lập: `auction.audit.queue` (`Audit.Worker`) và `auction.hub.queue` (`AuctionHub` nhận từ RabbitMQ rồi đẩy SignalR).
- **Tuần Bài 8 (Docker & Triển khai đa container):** Viết `Dockerfile` riêng cho từng service (`Auction.Api`, `BidValidation.Service`, `Audit.Worker`) và `docker-compose.yml` giao tiếp qua Docker network theo tên service (`http://bid-validation:5201`, `RabbitMQ__HostName=rabbitmq`).
