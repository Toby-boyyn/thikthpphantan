# Đề tài 10 — Hệ thống Đấu giá Trực tuyến (`AuctionSystem`)

> **Phạm vi hiện tại: Đủ kiến thức từ Bài 1 → hết Bài 4** (MEP + RESTful API + SignalR Realtime + GraphQL).
> **Chưa đưa vào** các phần chưa học (Bài 5 gRPC, Bài 6 RabbitMQ/Worker, Bài 7 Pub/Sub, Bài 8 Docker/DB), nhưng đã tách sẵn interface `IBidValidator` để các tuần sau gắn nối tiếp rất gọn.

## 1. Kiến trúc hiện tại (Bài 1 → Bài 4)

```text
Bidder.Client (HttpClient REST + GraphQL + SignalR HubConnection)
       |  REST (/auctions) & GraphQL (/graphql)    ^ SignalR (/hubs/auction)
       v                                           |
  Auction.Api (:5100)  -->  LocalBidValidator (IBidValidator)
       |                    AuctionStore (in-memory, SemaphoreSlim)
       v                    AuctionGraphqlEngine (POST /graphql)
  [Cập nhật giá & đóng phiên realtime theo nhóm auction-{id}]
```

## 2. Đối chiếu kiến thức từng bài học

| Bài học | Nội dung áp dụng trong `AuctionSystem` |
| :--- | :--- |
| **Bài 1 (MEP)** | Kết hợp Request–Reply (`REST`, `GraphQL`) và Push thời gian thực (`SignalR`). |
| **Bài 2 (RESTful API)** | Minimal API: `POST /auctions` (`201 Created` + `Location`), `GET /auctions` (hỗ trợ `?status=&keyword=`), `GET /auctions/{id:int}` (`404` khi không thấy), `POST /auctions/{id:int}/bids` (`400` khi sai luật), `GET /auctions/{id:int}/bids`, `POST /auctions/{id:int}/close`. |
| **Bài 3 (SignalR)** | `AuctionHub` tại `/hubs/auction`, quản lý nhóm `auction-{id}` (`JoinAuction`, `LeaveAuction`), đẩy `BidAccepted`, `AuctionEnded`, `SystemMessage`; phía Client có `WithAutomaticReconnect`, `Reconnecting`, `Reconnected` (tự vào lại nhóm), `Closed`. |
| **Bài 4 (REST & GraphQL)** | Endpoint `POST /graphql` (`AuctionGraphqlEngine`) cho phép client chọn đúng các trường cần lấy (`{ auctions { id productName currentPrice winner status } }`), trả `400` kèm `errors` khi gọi trường không hỗ trợ. |

## 3. Cách chạy (chỉ cần 2 cửa sổ PowerShell, không cần Docker)

### Cửa sổ 1 — Chạy `Auction.Api` (cổng `5100`)
```powershell
dotnet run --project src/Auction.Api --urls http://localhost:5100
```

### Cửa sổ 2 — Chạy `Bidder.Client`
- Chạy kịch bản demo tự động đủ REST + SignalR + GraphQL:
  ```powershell
  dotnet run --project src/Bidder.Client -- http://localhost:5100 --demo
  ```
- Chạy chế độ menu tương tác (mở 2–3 cửa sổ cùng `JoinAuction` một phiên để thấy SignalR cập nhật realtime):
  ```powershell
  dotnet run --project src/Bidder.Client -- http://localhost:5100
  ```

## 4. Lộ trình làm thêm mỗi tuần 1 phần (Bài 5 → Bài 8)
- **Tuần Bài 5 (gRPC):** Tách `LocalBidValidator` thành service độc lập `BidValidation.Service` với tệp `bid_validation.proto` và gọi qua `GrpcChannel` (kèm Deadline 3s).
- **Tuần Bài 6 (RabbitMQ + Worker):** Thêm `Auction.Contracts` + `Audit.Worker` lắng nghe hàng đợi `auction.audit.queue` (`autoAck=false`, `ACK/NACK`, khử trùng lặp) và `BackgroundService` tự đóng phiên hết giờ.
- **Tuần Bài 7 (Pub/Sub):** Dùng Fanout/Topic Exchange để RabbitMQ phát đồng thời sang cả `Audit.Worker` và `AuctionHub`.
- **Tuần Bài 8 (Database & Container):** Thay in-memory `AuctionStore` bằng SQLite/PostgreSQL + viết `Dockerfile` và `docker-compose.yml`.
