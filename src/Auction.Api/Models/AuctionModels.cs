namespace Auction.Api.Models;

public sealed record ApiError(string Code, string Message, long? MinAcceptable = null);

public sealed record CreateAuctionRequest(
    string ProductName,
    string? Description,
    long StartingPrice,
    long MinIncrement,
    DateTimeOffset? StartTime,
    DateTimeOffset EndTime);

public sealed record PlaceBidRequest(
    string Bidder,
    long Amount);

public sealed record BidDto(
    int Id,
    int AuctionId,
    string Bidder,
    long Amount,
    DateTimeOffset PlacedAt);

public sealed record AuctionDto(
    int Id,
    string ProductName,
    string Description,
    long StartingPrice,
    long MinIncrement,
    long CurrentPrice,
    string? HighestBidder,
    string? Winner,
    string Status, // Pending | Open | Ended
    DateTimeOffset StartTime,
    DateTimeOffset EndTime,
    int BidCount);

internal sealed class AuctionRecord
{
    public int Id { get; init; }
    public string ProductName { get; init; } = "";
    public string Description { get; init; } = "";
    public long StartingPrice { get; init; }
    public long MinIncrement { get; init; }
    public long CurrentPrice { get; set; }
    public string? HighestBidder { get; set; }
    public DateTimeOffset StartTime { get; init; }
    public DateTimeOffset EndTime { get; init; }
    public bool IsClosed { get; set; }
    public DateTimeOffset? ClosedAt { get; set; }
    public List<BidDto> Bids { get; } = [];

    public string ComputeStatus(DateTimeOffset now)
    {
        if (IsClosed || now >= EndTime) return "Ended";
        if (now < StartTime) return "Pending";
        return "Open";
    }

    public AuctionDto ToDto(DateTimeOffset now)
    {
        var status = ComputeStatus(now);
        return new AuctionDto(
            Id,
            ProductName,
            Description,
            StartingPrice,
            MinIncrement,
            CurrentPrice,
            HighestBidder,
            status == "Ended" ? HighestBidder : null,
            status,
            StartTime,
            EndTime,
            Bids.Count);
    }
}
