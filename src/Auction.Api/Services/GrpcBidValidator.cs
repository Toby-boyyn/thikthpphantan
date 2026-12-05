using BidValidation.Grpc;
using Grpc.Core;

namespace Auction.Api.Services;

/// <summary>
/// Kiểm tra lượt trả giá qua dịch vụ gRPC BidValidation.Service (Bài 5).
/// Đọc timeout từ cấu hình và chuyển tiếp X-Correlation-Id vào gRPC Metadata.
/// </summary>
public sealed class GrpcBidValidator(
    BidValidator.BidValidatorClient client,
    IConfiguration config)
{
    private readonly int _timeoutSeconds = config.GetValue("Services:BidValidationTimeoutSeconds", 3);

    public async Task<ValidateBidReply> ValidateAsync(
        ValidateBidRequest request,
        string? correlationId,
        CancellationToken ct)
    {
        var headers = new Metadata();
        if (!string.IsNullOrWhiteSpace(correlationId))
            headers.Add("x-correlation-id", correlationId);

        return await client.ValidateBidAsync(
            request,
            headers: headers,
            deadline: DateTime.UtcNow.AddSeconds(_timeoutSeconds),
            cancellationToken: ct);
    }
}
