using BidValidation.Grpc;
using Grpc.Core;

namespace Auction.Api.Services;

/// <summary>
/// Kiểm tra lượt trả giá qua dịch vụ gRPC BidValidation.Service (Bài 5 & Bài 8).
/// Đọc timeout/retry từ cấu hình, chuyển tiếp X-Correlation-Id vào gRPC Metadata,
/// và áp dụng Retry có giới hạn với Exponential Backoff + Jitter cho lỗi tạm thời.
/// </summary>
public sealed class GrpcBidValidator(
    BidValidator.BidValidatorClient client,
    IConfiguration config,
    ILogger<GrpcBidValidator> logger)
{
    private readonly int _timeoutSeconds = config.GetValue("Services:BidValidationTimeoutSeconds", 3);
    private readonly int _maxRetries = config.GetValue("Services:BidValidationMaxRetries", 2);

    public async Task<ValidateBidReply> ValidateAsync(
        ValidateBidRequest request,
        string? correlationId,
        CancellationToken ct)
    {
        var headers = new Metadata();
        if (!string.IsNullOrWhiteSpace(correlationId))
            headers.Add("x-correlation-id", correlationId);

        for (var attempt = 1; ; attempt++)
        {
            try
            {
                return await client.ValidateBidAsync(
                    request,
                    headers: headers,
                    deadline: DateTime.UtcNow.AddSeconds(_timeoutSeconds),
                    cancellationToken: ct);
            }
            catch (RpcException ex) when (
                attempt <= _maxRetries
                && !ct.IsCancellationRequested
                && (ex.StatusCode == StatusCode.Unavailable || ex.StatusCode == StatusCode.DeadlineExceeded))
            {
                // Exponential Backoff + Jitter (Mục 8.1.5 & 8.2.7) tránh dồn dập khi đích đang quá tải
                var baseDelayMs = 200 * (1 << (attempt - 1));
                var jitterMs = Random.Shared.Next(50, 150);
                var waitMs = baseDelayMs + jitterMs;

                logger.LogWarning(
                    "gRPC BidValidation loi tam thoi ({StatusCode}) [CorrId={CorrelationId}] lan {Attempt}/{MaxRetries}. Thu lai sau {DelayMs}ms...",
                    ex.StatusCode, correlationId ?? "no-corr", attempt, _maxRetries, waitMs);

                await Task.Delay(waitMs, ct);
            }
        }
    }
}
