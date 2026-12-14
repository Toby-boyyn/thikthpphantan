namespace Auction.Contracts;

/// <summary>
/// Tên Exchange, Routing Key, Queue và loại sự kiện dùng chung cho kiến trúc Pub/Sub (Bài 7).
/// </summary>
public static class ExchangeNames
{
    public const string AuctionEvents = "auction.events";
    public const string DeadLetter = "auction.dlx";
}

public static class RoutingKeys
{
    public const string BidAccepted = "auction.bid.accepted";
    public const string AuctionEnded = "auction.ended";
    public const string AllAuctionEvents = "auction.#";
    public const string AuditDeadLetter = "auction.audit.dlq";
    public const string HubDeadLetter = "auction.hub.dlq";
}

public static class QueueNames
{
    public const string AuditQueue = "auction.audit.queue";
    public const string AuditDeadLetterQueue = "auction.audit.dlq";
    public const string HubQueue = "auction.hub.queue";
    public const string HubDeadLetterQueue = "auction.hub.dlq";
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
