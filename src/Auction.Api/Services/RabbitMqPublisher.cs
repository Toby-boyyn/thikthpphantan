using System.Text;
using System.Text.Json;
using Auction.Contracts;
using RabbitMQ.Client;

namespace Auction.Api.Services;

/// <summary>
/// RabbitMQ Publisher dạng Singleton (Bài 6).
/// Đọc cấu hình từ appsettings.json / biến môi trường (RabbitMQ__HostName, Port, UserName, Password).
/// Nếu broker tạm dừng, API ghi log cảnh báo và vẫn phục vụ REST/SignalR thay vì sập tiến trình.
/// </summary>
public sealed class RabbitMqPublisher(IConfiguration config, ILogger<RabbitMqPublisher> logger) : IAsyncDisposable
{
    private readonly SemaphoreSlim _connLock = new(1, 1);
    private IConnection? _connection;
    private IChannel? _channel;

    private async Task<IChannel?> EnsureChannelAsync(CancellationToken ct)
    {
        if (_channel is { IsOpen: true }) return _channel;

        await _connLock.WaitAsync(ct);
        try
        {
            if (_channel is { IsOpen: true }) return _channel;

            var host = config["RabbitMQ:HostName"] ?? "localhost";
            var port = config.GetValue("RabbitMQ:Port", 5672);
            var user = config["RabbitMQ:UserName"] ?? "guest";
            var pass = config["RabbitMQ:Password"] ?? "guest";

            var factory = new ConnectionFactory
            {
                HostName = host,
                Port = port,
                UserName = user,
                Password = pass,
                AutomaticRecoveryEnabled = true,
                NetworkRecoveryInterval = TimeSpan.FromSeconds(10)
            };

            _connection = await factory.CreateConnectionAsync(ct);
            _channel = await _connection.CreateChannelAsync(cancellationToken: ct);

            await _channel.QueueDeclareAsync(
                queue: QueueNames.AuditQueue,
                durable: true,
                exclusive: false,
                autoDelete: false,
                arguments: null,
                cancellationToken: ct);

            logger.LogInformation("Da ket noi RabbitMQ tai {Host}:{Port} va khai bao queue '{Queue}'.",
                host, port, QueueNames.AuditQueue);
            return _channel;
        }
        catch (Exception ex)
        {
            logger.LogWarning("Tam thoi khong ket noi duoc RabbitMQ ({Message}). Su kien chua duoc day vao queue.", ex.Message);
            return null;
        }
        finally { _connLock.Release(); }
    }

    public Task<bool> PublishBidAcceptedAsync(BidAcceptedEvent ev, CancellationToken ct) =>
        PublishAsync(EventTypes.BidAccepted, ev.EventId, ev.CorrelationId, ev, ct);

    public Task<bool> PublishAuctionEndedAsync(AuctionEndedEvent ev, CancellationToken ct) =>
        PublishAsync(EventTypes.AuctionEnded, ev.EventId, ev.CorrelationId, ev, ct);

    private async Task<bool> PublishAsync<T>(
        string eventType, string eventId, string correlationId, T payload, CancellationToken ct)
    {
        var ch = await EnsureChannelAsync(ct);
        if (ch is null) return false;

        try
        {
            var body = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(payload));
            var props = new BasicProperties
            {
                ContentType = "application/json",
                MessageId = eventId,
                CorrelationId = correlationId,
                Type = eventType,
                Persistent = true
            };

            await ch.BasicPublishAsync(
                exchange: string.Empty,
                routingKey: QueueNames.AuditQueue,
                mandatory: false,
                basicProperties: props,
                body: body,
                cancellationToken: ct);

            logger.LogInformation("[{CorrelationId}] Da publish {Type} ({EventId}) vao queue '{Queue}'.",
                correlationId, eventType, eventId, QueueNames.AuditQueue);
            return true;
        }
        catch (Exception ex)
        {
            logger.LogWarning("[{CorrelationId}] Loi publish {Type} len RabbitMQ: {Message}",
                correlationId, eventType, ex.Message);
            return false;
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_channel is not null) await _channel.DisposeAsync();
        if (_connection is not null) await _connection.DisposeAsync();
        _connLock.Dispose();
    }
}
