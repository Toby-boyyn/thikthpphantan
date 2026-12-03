using BidValidation.Grpc;
using Grpc.Core;

namespace BidValidation.Service.Services;

/// <summary>
/// Dịch vụ kiểm tra lượt trả giá độc lập qua gRPC (Bài 5).
/// Đọc x-correlation-id từ gRPC metadata để nối log cùng Auction.Api (HUONG-DAN-CHUNG.md).
/// </summary>
public sealed class BidValidatorService(ILogger<BidValidatorService> logger) : BidValidator.BidValidatorBase
{
    private const long MaxJumpFactor = 10;

    public override Task<ValidateBidReply> ValidateBid(ValidateBidRequest request, ServerCallContext context)
    {
        var corrId = context.RequestHeaders.GetValue("x-correlation-id") ?? "no-corr";

        if (request.AuctionId <= 0 || request.MinIncrement <= 0 || request.CurrentPrice < 0)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument,
                "Request thieu thong tin phien dau gia (auction_id / min_increment / current_price)."));
        }

        var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        var minAcceptable = request.HasBids
            ? request.CurrentPrice + request.MinIncrement
            : request.CurrentPrice;

        ValidateBidReply reply;
        if (string.IsNullOrWhiteSpace(request.Bidder))
            reply = Reject("INVALID_BIDDER", "Ten nguoi tra gia khong duoc de trong.", minAcceptable);
        else if (request.Amount <= 0)
            reply = Reject("INVALID_AMOUNT", "Muc gia phai lon hon 0.", minAcceptable);
        else if (request.IsClosed || now >= request.EndTimeUnixMs)
            reply = Reject("AUCTION_ENDED", "Phien dau gia da ket thuc.", minAcceptable);
        else if (now < request.StartTimeUnixMs)
            reply = Reject("AUCTION_NOT_STARTED", "Phien dau gia chua bat dau.", minAcceptable);
        else if (request.HasBids &&
                 string.Equals(request.HighestBidder, request.Bidder.Trim(), StringComparison.OrdinalIgnoreCase))
            reply = Reject("ALREADY_HIGHEST", "Ban dang la nguoi tra gia cao nhat, khong can tu vuot gia minh.", minAcceptable);
        else if (request.Amount < minAcceptable)
            reply = Reject("BID_TOO_LOW",
                $"Gia phai tu {minAcceptable:N0} tro len (gia hien tai {request.CurrentPrice:N0}, buoc gia {request.MinIncrement:N0}).",
                minAcceptable);
        else if (request.CurrentPrice > 0 && request.Amount > request.CurrentPrice * MaxJumpFactor)
            reply = Reject("BID_TOO_HIGH",
                $"Gia vuot qua {MaxJumpFactor} lan gia hien tai, co the ban nhap nham.", minAcceptable);
        else
            reply = new ValidateBidReply { IsValid = true, Message = "Hop le", MinAcceptable = minAcceptable };

        logger.LogInformation("[{CorrelationId}] gRPC ValidateBid auction=#{AuctionId} bidder={Bidder} amount={Amount:N0} -> {Result} {Code}",
            corrId, request.AuctionId, request.Bidder, request.Amount, reply.IsValid ? "OK" : "REJECT", reply.ErrorCode);

        return Task.FromResult(reply);
    }

    private static ValidateBidReply Reject(string code, string message, long minAcceptable) =>
        new() { IsValid = false, ErrorCode = code, Message = message, MinAcceptable = minAcceptable };
}
