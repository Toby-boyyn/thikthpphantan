namespace Auction.Api.Middleware;

/// <summary>
/// Gắn Correlation ID (X-Correlation-Id) cho mọi yêu cầu HTTP để theo dõi luồng xử lý
/// xuyên suốt từ REST API -> gRPC -> RabbitMQ -> Audit Worker (HUONG-DAN-CHUNG.md).
/// </summary>
public sealed class CorrelationIdMiddleware(RequestDelegate next, ILogger<CorrelationIdMiddleware> logger)
{
    public const string HeaderName = "X-Correlation-Id";

    public async Task InvokeAsync(HttpContext context)
    {
        var correlationId = context.Request.Headers[HeaderName].FirstOrDefault();
        if (string.IsNullOrWhiteSpace(correlationId))
            correlationId = $"corr-{Guid.NewGuid():N}"[..17];

        context.Items[HeaderName] = correlationId;
        context.Response.Headers[HeaderName] = correlationId;

        using (logger.BeginScope(new Dictionary<string, object> { ["CorrelationId"] = correlationId }))
        {
            var sw = System.Diagnostics.Stopwatch.StartNew();
            await next(context);
            sw.Stop();
            logger.LogInformation("[{CorrelationId}] {Method} {Path} -> {StatusCode} ({ElapsedMs}ms)",
                correlationId, context.Request.Method, context.Request.Path,
                context.Response.StatusCode, sw.ElapsedMilliseconds);
        }
    }
}
