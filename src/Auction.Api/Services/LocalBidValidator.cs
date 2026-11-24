namespace Auction.Api.Services;

public sealed record BidValidationResult(
    bool IsValid,
    string? ErrorCode = null,
    string? Message = null,
    long MinAcceptable = 0);

/// <summary>
/// Interface kiểm tra lượt trả giá (giai đoạn Bài 1–4 chạy cục bộ trong Auction.Api).
/// Tuần Bài 5 sẽ thay bằng bản gọi dịch vụ gRPC độc lập mà không phải sửa các endpoint REST.
/// </summary>
public interface IBidValidator
{
    BidValidationResult Validate(
        string? bidder,
        long amount,
        long currentPrice,
        long minIncrement,
        string? highestBidder,
        bool hasBids,
        DateTimeOffset startTime,
        DateTimeOffset endTime,
        bool isClosed);
}

public sealed class LocalBidValidator : IBidValidator
{
    private const long MaxJumpFactor = 10;

    public BidValidationResult Validate(
        string? bidder,
        long amount,
        long currentPrice,
        long minIncrement,
        string? highestBidder,
        bool hasBids,
        DateTimeOffset startTime,
        DateTimeOffset endTime,
        bool isClosed)
    {
        var now = DateTimeOffset.UtcNow;
        var minAcceptable = hasBids ? currentPrice + minIncrement : currentPrice;

        if (string.IsNullOrWhiteSpace(bidder))
            return new(false, "INVALID_BIDDER", "Ten nguoi tra gia khong duoc de trong.", minAcceptable);
        if (amount <= 0)
            return new(false, "INVALID_AMOUNT", "Muc gia phai lon hon 0.", minAcceptable);
        if (isClosed || now >= endTime)
            return new(false, "AUCTION_ENDED", "Phien dau gia da ket thuc.", minAcceptable);
        if (now < startTime)
            return new(false, "AUCTION_NOT_STARTED", "Phien dau gia chua bat dau.", minAcceptable);
        if (hasBids && string.Equals(highestBidder, bidder.Trim(), StringComparison.OrdinalIgnoreCase))
            return new(false, "ALREADY_HIGHEST", "Ban dang la nguoi tra gia cao nhat, khong can tu vuot gia minh.", minAcceptable);
        if (amount < minAcceptable)
            return new(false, "BID_TOO_LOW",
                $"Gia phai tu {minAcceptable:N0} tro len (gia hien tai {currentPrice:N0}, buoc gia {minIncrement:N0}).",
                minAcceptable);
        if (currentPrice > 0 && amount > currentPrice * MaxJumpFactor)
            return new(false, "BID_TOO_HIGH",
                $"Gia vuot qua {MaxJumpFactor} lan gia hien tai, co the ban nhap nham.", minAcceptable);

        return new(true, null, "Hop le", minAcceptable);
    }
}
