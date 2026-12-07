namespace Auction.Contracts;

/// <summary>
/// Tên hàng đợi và loại sự kiện dùng chung giữa Auction.Api và Audit.Worker (Bài 6).
/// </summary>
public static class QueueNames
{
    public const string AuditQueue = "auction.audit.queue";
}

public static class EventTypes
{
    public const string BidAccepted = "BidAccepted";
    public const string AuctionEnded = "AuctionEnded";
}

public sealed record BidAcceptedEvent(
    string EventId,
    string CorrelationId,
    int AuctionId,
    string ProductName,
    int BidId,
    string Bidder,
    long Amount,
    long PreviousPrice,
    DateTimeOffset PlacedAt);

public sealed record AuctionEndedEvent(
    string EventId,
    string CorrelationId,
    int AuctionId,
    string ProductName,
    string? Winner,
    long FinalPrice,
    int TotalBids,
    DateTimeOffset EndedAt);
