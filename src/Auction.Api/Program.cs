using Auction.Api.Hubs;
using Auction.Api.Middleware;
using Auction.Api.Models;
using Auction.Api.Services;
using Microsoft.AspNetCore.SignalR;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddSingleton<AuctionStore>();
builder.Services.AddSingleton<IBidValidator, LocalBidValidator>();
builder.Services.AddSignalR();

var app = builder.Build();
app.UseMiddleware<CorrelationIdMiddleware>();

// Health check & status (Bài 2 & HUONG-DAN-CHUNG)
app.MapGet("/", () => Results.Ok(new
{
    service = "Auction.Api",
    scope = "Bai 1 - Bai 4 (REST + SignalR + GraphQL + SQLite)",
    status = "running",
    rest = "/auctions",
    graphql = "/graphql",
    hub = "/hubs/auction",
    health = "/health"
}));

app.MapGet("/health", async (AuctionStore store, CancellationToken ct) =>
{
    var list = await store.GetAllAsync(null, null, ct);
    return Results.Ok(new { status = "Healthy", auctions = list.Count, timestamp = DateTimeOffset.UtcNow });
});

// === BÀI 2: RESTful API ===

// 1. Tạo phiên đấu giá mới
app.MapPost("/auctions", async (CreateAuctionRequest req, AuctionStore store, CancellationToken ct) =>
{
    if (string.IsNullOrWhiteSpace(req.ProductName))
        return Results.BadRequest(new ApiError("INVALID_AUCTION", "Ten san pham khong duoc de trong."));
    if (req.StartingPrice <= 0 || req.MinIncrement <= 0)
        return Results.BadRequest(new ApiError("INVALID_AUCTION", "Gia khoi diem va buoc gia phai lon hon 0."));

    var start = req.StartTime ?? DateTimeOffset.UtcNow;
    if (req.EndTime <= start)
        return Results.BadRequest(new ApiError("INVALID_AUCTION", "Thoi gian ket thuc phai sau thoi gian bat dau."));

    var created = await store.CreateAsync(req, ct);
    return Results.Created($"/auctions/{created.Id}", created);
});

// 2. Tra cứu danh sách phiên (có lọc query string ?status=&keyword= - Bài 2 mở rộng)
app.MapGet("/auctions", async (string? status, string? keyword, AuctionStore store, CancellationToken ct) =>
{
    var list = await store.GetAllAsync(status, keyword, ct);
    return Results.Ok(list);
});

// 3. Tra cứu chi tiết 1 phiên đấu giá
app.MapGet("/auctions/{id:int}", async (int id, AuctionStore store, CancellationToken ct) =>
{
    var auction = await store.GetByIdAsync(id, ct);
    return auction is null
        ? Results.NotFound(new ApiError("AUCTION_NOT_FOUND", $"Khong tim thay phien dau gia #{id}."))
        : Results.Ok(auction);
});

// 4. Gửi mức giá mới -> kiểm tra (LocalBidValidator; Bài 5 sẽ tách sang gRPC) -> lưu -> đẩy SignalR
app.MapPost("/auctions/{id:int}/bids", async (
    int id,
    PlaceBidRequest req,
    AuctionStore store,
    IBidValidator validator,
    IHubContext<AuctionHub> hub,
    CancellationToken ct) =>
{
    var result = await store.PlaceBidAsync(id, req, validator, ct);
    if (!result.Found)
        return Results.NotFound(result.Error);
    if (result.Error is not null)
        return Results.BadRequest(result.Error);

    // Bài 3: Phát cập nhật thời gian thực tới các client đang theo dõi nhóm auction-{id}
    await hub.Clients.Group(AuctionHub.GroupName(id))
        .SendAsync("BidAccepted", result.Notice!, ct);

    return Results.Created($"/auctions/{id}/bids", new
    {
        bid = result.Bid,
        auction = result.Auction
    });
});

// 5. Tra cứu lịch sử trả giá của một phiên
app.MapGet("/auctions/{id:int}/bids", async (int id, AuctionStore store, CancellationToken ct) =>
{
    var bids = await store.GetBidsAsync(id, ct);
    return bids is null
        ? Results.NotFound(new ApiError("AUCTION_NOT_FOUND", $"Khong tim thay phien dau gia #{id}."))
        : Results.Ok(bids);
});

// 6. Kết thúc phiên đấu giá & xác định người thắng -> đẩy SignalR
app.MapPost("/auctions/{id:int}/close", async (
    int id,
    AuctionStore store,
    IHubContext<AuctionHub> hub,
    CancellationToken ct) =>
{
    var res = await store.CloseAsync(id, ct);
    if (!res.Found)
        return Results.NotFound(new ApiError("AUCTION_NOT_FOUND", $"Khong tim thay phien dau gia #{id}."));
    if (res.AlreadyClosed)
        return Results.Conflict(new ApiError("ALREADY_CLOSED", $"Phien #{id} da ket thuc truoc do."));

    await hub.Clients.Group(AuctionHub.GroupName(id))
        .SendAsync("AuctionEnded", res.Notice!, ct);

    return Results.Ok(new { auction = res.Auction, endedEvent = res.Notice });
});

// === BÀI 4: GraphQL truy vấn linh hoạt trường dữ liệu ===
app.MapPost("/graphql", async (GraphqlRequest req, AuctionStore store, CancellationToken ct) =>
{
    var auctions = await store.GetAllAsync(null, null, ct);
    var response = AuctionGraphqlEngine.ExecuteQuery(req.Query, auctions);
    return response.HasErrors ? Results.BadRequest(response) : Results.Ok(response);
});

// === BÀI 3: SignalR Hub ===
app.MapHub<AuctionHub>("/hubs/auction");

app.Run();
