using System.Text;
using System.Text.Json;
using Auction.Contracts;
using RabbitMQ.Client;

namespace Auction.Api.Services;

/// <summary>
/// RabbitMQ Publisher theo mô hình Pub/Sub với Topic Exchange (Bài 7).
/// Publish sự kiện lên exchange 'auction.events' để phân phối đồng thời tới
/// AuctionHubEventConsumer (SignalR) và Audit.Worker (SQLite Audit).
/// </summary>
public sealed class RabbitMqPublisher(IConfiguration config, ILogger<RabbitMqPublisher> logger) : IAsyncDisposable
{
    private readonly SemaphoreSlim _connLock = new(1, 1);
    private IConnection? _connection;
    private IChannel? _channel;

    public bool IsConnected => _channel is { IsOpen: true };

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

            await _channel.ExchangeDeclareAsync(
                exchange: ExchangeNames.AuctionEvents,
                type: ExchangeType.Topic,
                durable: true,
                autoDelete: false,
                arguments: null,
                cancellationToken: ct);

            logger.LogInformation("Da ket noi RabbitMQ tai {Host}:{Port} va khai bao topic exchange '{Exchange}'.",
                host, port, ExchangeNames.AuctionEvents);
            return _channel;
        }
        catch (Exception ex)
        {
            logger.LogWarning("Tam thoi khong ket noi duoc RabbitMQ ({Message}). Su kien chua duoc publish len exchange.", ex.Message);
            return null;
        }
        finally { _connLock.Release(); }
    }

    public Task<bool> PublishBidAcceptedAsync(BidAcceptedEvent ev, CancellationToken ct) =>
        PublishAsync(EventTypes.BidAccepted, RoutingKeys.BidAccepted, ev.EventId, ev.CorrelationId, ev, ct);

    public Task<bool> PublishAuctionEndedAsync(AuctionEndedEvent ev, CancellationToken ct) =>
        PublishAsync(EventTypes.AuctionEnded, RoutingKeys.AuctionEnded, ev.EventId, ev.CorrelationId, ev, ct);

    private async Task<bool> PublishAsync<T>(
        string eventType, string routingKey, string eventId, string correlationId, T payload, CancellationToken ct)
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
                exchange: ExchangeNames.AuctionEvents,
                routingKey: routingKey,
                mandatory: false,
                basicProperties: props,
                body: body,
                cancellationToken: ct);

            logger.LogInformation("[{CorrelationId}] Da publish {Type} ({EventId}) len exchange '{Exchange}' voi routingKey '{RoutingKey}'.",
                correlationId, eventType, eventId, ExchangeNames.AuctionEvents, routingKey);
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
