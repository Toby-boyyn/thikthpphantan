using Auction.Api.Hubs;
using Auction.Api.Middleware;
using Auction.Api.Models;
using Auction.Api.Services;
using BidValidation.Grpc;
using Grpc.Core;
using Grpc.Net.Client;
using Microsoft.AspNetCore.SignalR;

var builder = WebApplication.CreateBuilder(args);

var grpcAddress = builder.Configuration["Services:BidValidationUrl"] ?? "http://localhost:5201";

builder.Services.AddSingleton<AuctionStore>();
builder.Services.AddSingleton<RabbitMqPublisher>();
builder.Services.AddSingleton(_ => GrpcChannel.ForAddress(grpcAddress));
builder.Services.AddSingleton(sp => new BidValidator.BidValidatorClient(sp.GetRequiredService<GrpcChannel>()));
builder.Services.AddSingleton<GrpcBidValidator>();
builder.Services.AddSignalR();
builder.Services.AddHostedService<AuctionExpirationWorker>();
builder.Services.AddHostedService<AuctionHubEventConsumer>();

var app = builder.Build();
app.UseMiddleware<CorrelationIdMiddleware>();

// Health check & status (Bài 2, 7 & HUONG-DAN-CHUNG)
app.MapGet("/", () => Results.Ok(new
{
    service = "Auction.Api",
    scope = "Bai 1 - Bai 8 (REST + SignalR + GraphQL + SQLite + gRPC + RabbitMQ Pub/Sub + DLQ + Docker Compose)",
    status = "running",
    rest = "/auctions",
    graphql = "/graphql",
    hub = "/hubs/auction",
    bidValidationGrpc = grpcAddress,
    health = "/health"
}));

app.MapGet("/health", async (AuctionStore store, RabbitMqPublisher publisher, CancellationToken ct) =>
{
    var list = await store.GetAllAsync(null, null, ct);
    return Results.Ok(new
    {
        status = "Healthy",
        auctions = list.Count,
        bidValidationGrpc = grpcAddress,
        rabbitMqConnected = publisher.IsConnected,
        timestamp = DateTimeOffset.UtcNow
    });
});

// === BÀI 2: RESTful API ===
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

app.MapGet("/auctions", async (string? status, string? keyword, AuctionStore store, CancellationToken ct) =>
{
    var list = await store.GetAllAsync(status, keyword, ct);
    return Results.Ok(list);
});

app.MapGet("/auctions/{id:int}", async (int id, AuctionStore store, CancellationToken ct) =>
{
    var auction = await store.GetByIdAsync(id, ct);
    return auction is null
        ? Results.NotFound(new ApiError("AUCTION_NOT_FOUND", $"Khong tim thay phien dau gia #{id}."))
        : Results.Ok(auction);
});

// === BÀI 5 + 6: gRPC BidValidation -> SQLite -> RabbitMQ (Audit) + SignalR ===
app.MapPost("/auctions/{id:int}/bids", async (
    int id,
    PlaceBidRequest req,
    HttpContext httpContext,
    AuctionStore store,
    GrpcBidValidator validator,
    RabbitMqPublisher publisher,
    IHubContext<AuctionHub> hub,
    CancellationToken ct) =>
{
    var corrId = httpContext.Items[CorrelationIdMiddleware.HeaderName]?.ToString();
    try
    {
        var result = await store.PlaceBidAsync(id, req, validator, corrId, ct);
        if (!result.Found)
            return Results.NotFound(result.Error);
        if (result.Error is not null)
            return Results.BadRequest(result.Error);

        var ev = result.Event!;
        var published = await publisher.PublishBidAcceptedAsync(ev, ct);

        // Khi RabbitMQ hoạt động, AuctionHubEventConsumer sẽ nhận sự kiện từ exchange 'auction.events' và đẩy SignalR.
        // Nếu broker tạm dừng, fallback đẩy trực tiếp qua SignalR để client vẫn nhận được cập nhật realtime.
        if (!published)
        {
            await hub.Clients.Group(AuctionHub.GroupName(id))
                .SendAsync("BidAccepted", ev, ct);
        }

        return Results.Created($"/auctions/{id}/bids", new
        {
            bid = result.Bid,
            auction = result.Auction,
            eventPublished = published,
            auditQueued = published,
            correlationId = ev.CorrelationId
        });
    }
    catch (RpcException ex) when (ex.StatusCode == StatusCode.DeadlineExceeded)
    {
        return Results.Json(
            new ApiError("VALIDATION_TIMEOUT", "Dich vu kiem tra gia (gRPC) phan hoi qua han."),
            statusCode: StatusCodes.Status504GatewayTimeout);
    }
    catch (RpcException ex) when (ex.StatusCode == StatusCode.Unavailable)
    {
        return Results.Json(
            new ApiError("VALIDATION_UNAVAILABLE", $"Khong ket noi duoc BidValidation.Service tai {grpcAddress}."),
            statusCode: StatusCodes.Status503ServiceUnavailable);
    }
    catch (RpcException ex)
    {
        return Results.BadRequest(new ApiError($"GRPC_{ex.StatusCode}", ex.Status.Detail));
    }
});

app.MapGet("/auctions/{id:int}/bids", async (int id, AuctionStore store, CancellationToken ct) =>
{
    var bids = await store.GetBidsAsync(id, ct);
    return bids is null
        ? Results.NotFound(new ApiError("AUCTION_NOT_FOUND", $"Khong tim thay phien dau gia #{id}."))
        : Results.Ok(bids);
});

app.MapPost("/auctions/{id:int}/close", async (
    int id,
    HttpContext httpContext,
    AuctionStore store,
    RabbitMqPublisher publisher,
    IHubContext<AuctionHub> hub,
    CancellationToken ct) =>
{
    var corrId = httpContext.Items[CorrelationIdMiddleware.HeaderName]?.ToString();
    var res = await store.CloseAsync(id, corrId, ct);
    if (!res.Found)
        return Results.NotFound(new ApiError("AUCTION_NOT_FOUND", $"Khong tim thay phien dau gia #{id}."));
    if (res.AlreadyClosed)
        return Results.Conflict(new ApiError("ALREADY_CLOSED", $"Phien #{id} da ket thuc truoc do."));

    var ev = res.Event!;
    var published = await publisher.PublishAuctionEndedAsync(ev, ct);
    if (!published)
    {
        await hub.Clients.Group(AuctionHub.GroupName(id))
            .SendAsync("AuctionEnded", ev, ct);
    }

    return Results.Ok(new { auction = res.Auction, endedEvent = ev, eventPublished = published, auditQueued = published });
});

// === BÀI 4: GraphQL ===
app.MapPost("/graphql", async (GraphqlRequest req, AuctionStore store, CancellationToken ct) =>
{
    var auctions = await store.GetAllAsync(null, null, ct);
    var response = AuctionGraphqlEngine.ExecuteQuery(req.Query, auctions);
    return response.HasErrors ? Results.BadRequest(response) : Results.Ok(response);
});

// === BÀI 3: SignalR Hub ===
app.MapHub<AuctionHub>("/hubs/auction");

app.Run();
