using System.Text;
using System.Text.Json;
using Auction.Api.Hubs;
using Auction.Contracts;
using Microsoft.AspNetCore.SignalR;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Auction.Api.Services;

/// <summary>
/// Subscriber 1 của kiến trúc Pub/Sub (Bài 7):
/// Lắng nghe queue 'auction.hub.queue' (bind với topic exchange 'auction.events' qua 'auction.#')
/// để đẩy cập nhật realtime (BidAccepted, AuctionEnded) tới các Bidder.Client qua SignalR AuctionHub.
/// Hỗ trợ retry khi kết nối/xử lý lỗi và Dead-Letter Queue ('auction.hub.dlq').
/// </summary>
public sealed class AuctionHubEventConsumer(
    IConfiguration config,
    IHubContext<AuctionHub> hub,
    ILogger<AuctionHubEventConsumer> logger) : BackgroundService
{
    private const int MaxProcessRetries = 3;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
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

        IConnection? connection = null;
        while (!stoppingToken.IsCancellationRequested && connection is null)
        {
            try
            {
                connection = await factory.CreateConnectionAsync(stoppingToken);
            }
            catch (Exception ex) when (!stoppingToken.IsCancellationRequested)
            {
                logger.LogWarning("AuctionHubEventConsumer chua ket noi duoc RabbitMQ tai {Host}:{Port} ({Message}). Thu lai sau 5s...",
                    host, port, ex.Message);
                await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);
            }
        }

        if (connection is null) return;

        await using var connDisposable = connection;
        await using var channel = await connection.CreateChannelAsync(cancellationToken: stoppingToken);

        connection.ConnectionShutdownAsync += (_, args) =>
        {
            logger.LogWarning("AuctionHubEventConsumer mat ket noi RabbitMQ: {Reason}", args.ReplyText);
            return Task.CompletedTask;
        };
        connection.RecoverySucceededAsync += (_, _) =>
        {
            logger.LogInformation("AuctionHubEventConsumer da khoi phuc ket noi RabbitMQ thanh cong.");
            return Task.CompletedTask;
        };

        // Khai báo Topic Exchange chính và Dead-Letter Exchange
        await channel.ExchangeDeclareAsync(ExchangeNames.AuctionEvents, ExchangeType.Topic, durable: true, autoDelete: false, cancellationToken: stoppingToken);
        await channel.ExchangeDeclareAsync(ExchangeNames.DeadLetter, ExchangeType.Direct, durable: true, autoDelete: false, cancellationToken: stoppingToken);

        // Khai báo Dead-Letter Queue cho Hub consumer
        await channel.QueueDeclareAsync(QueueNames.HubDeadLetterQueue, durable: true, exclusive: false, autoDelete: false, cancellationToken: stoppingToken);
        await channel.QueueBindAsync(QueueNames.HubDeadLetterQueue, ExchangeNames.DeadLetter, RoutingKeys.HubDeadLetter, cancellationToken: stoppingToken);

        // Khai báo Queue chính gắn DLX và bind vào Topic Exchange 'auction.events'
        var queueArgs = new Dictionary<string, object?>
        {
            ["x-dead-letter-exchange"] = ExchangeNames.DeadLetter,
            ["x-dead-letter-routing-key"] = RoutingKeys.HubDeadLetter
        };
        await channel.QueueDeclareAsync(QueueNames.HubQueue, durable: true, exclusive: false, autoDelete: false, arguments: queueArgs, cancellationToken: stoppingToken);
        await channel.QueueBindAsync(QueueNames.HubQueue, ExchangeNames.AuctionEvents, RoutingKeys.AllAuctionEvents, cancellationToken: stoppingToken);
        await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 10, global: false, cancellationToken: stoppingToken);

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, eventArgs) =>
        {
            var eventType = eventArgs.BasicProperties.Type ?? "";
            var corrId = eventArgs.BasicProperties.CorrelationId ?? "no-corr";
            var json = Encoding.UTF8.GetString(eventArgs.Body.Span);

            try
            {
                await DispatchWithRetryAsync(eventType, corrId, json, stoppingToken);
                await channel.BasicAckAsync(eventArgs.DeliveryTag, multiple: false, cancellationToken: stoppingToken);
            }
            catch (JsonException ex)
            {
                logger.LogError("[{CorrelationId}] Loi JSON tai HubConsumer (Tag={Tag}): {Message} -> Chuyen DLQ '{Dlq}'",
                    corrId, eventArgs.DeliveryTag, ex.Message, QueueNames.HubDeadLetterQueue);
                await channel.BasicNackAsync(eventArgs.DeliveryTag, multiple: false, requeue: false, cancellationToken: stoppingToken);
            }
            catch (NotSupportedException ex)
            {
                logger.LogWarning("[{CorrelationId}] {Message} -> Chuyen DLQ '{Dlq}'",
                    corrId, ex.Message, QueueNames.HubDeadLetterQueue);
                await channel.BasicNackAsync(eventArgs.DeliveryTag, multiple: false, requeue: false, cancellationToken: stoppingToken);
            }
            catch (Exception ex)
            {
                logger.LogError("[{CorrelationId}] Loi xu ly SignalR sau {Retries} lan thu (Tag={Tag}): {Message} -> Chuyen DLQ '{Dlq}'",
                    corrId, MaxProcessRetries, eventArgs.DeliveryTag, ex.Message, QueueNames.HubDeadLetterQueue);
                await channel.BasicNackAsync(eventArgs.DeliveryTag, multiple: false, requeue: false, cancellationToken: stoppingToken);
            }
        };

        await channel.BasicConsumeAsync(
            queue: QueueNames.HubQueue,
            autoAck: false,
            consumer: consumer,
            cancellationToken: stoppingToken);

        logger.LogInformation("AuctionHubEventConsumer dang lang nghe queue '{Queue}' (bind '{Exchange}' / '{RoutingKey}').",
            QueueNames.HubQueue, ExchangeNames.AuctionEvents, RoutingKeys.AllAuctionEvents);

        try
        {
            await Task.Delay(Timeout.InfiniteTimeSpan, stoppingToken);
        }
        catch (OperationCanceledException)
        {
            logger.LogInformation("AuctionHubEventConsumer dang dung...");
        }
    }

    private async Task DispatchWithRetryAsync(string eventType, string corrId, string json, CancellationToken ct)
    {
        for (var attempt = 1; attempt <= MaxProcessRetries; attempt++)
        {
            try
            {
                if (eventType == EventTypes.BidAccepted)
                {
                    var ev = JsonSerializer.Deserialize<BidAcceptedEvent>(json)
                             ?? throw new JsonException("BidAcceptedEvent null");
                    await hub.Clients.Group(AuctionHub.GroupName(ev.AuctionId))
                        .SendAsync("BidAccepted", ev, ct);
                    logger.LogInformation("[{CorrelationId}] HubConsumer da phat SignalR BidAccepted cho phien #{AuctionId} ({Bidder}: {Amount:N0}).",
                        corrId, ev.AuctionId, ev.Bidder, ev.Amount);
                    return;
                }

                if (eventType == EventTypes.AuctionEnded)
                {
                    var ev = JsonSerializer.Deserialize<AuctionEndedEvent>(json)
                             ?? throw new JsonException("AuctionEndedEvent null");
                    await hub.Clients.Group(AuctionHub.GroupName(ev.AuctionId))
                        .SendAsync("AuctionEnded", ev, ct);
                    logger.LogInformation("[{CorrelationId}] HubConsumer da phat SignalR AuctionEnded cho phien #{AuctionId} (Winner={Winner}).",
                        corrId, ev.AuctionId, ev.Winner ?? "(khong co)");
                    return;
                }

                throw new NotSupportedException($"Su kien khong ho tro '{eventType}'.");
            }
            catch (JsonException) { throw; }
            catch (NotSupportedException) { throw; }
            catch (Exception ex) when (attempt < MaxProcessRetries && !ct.IsCancellationRequested)
            {
                var delay = TimeSpan.FromMilliseconds(200 * Math.Pow(2, attempt - 1));
                logger.LogWarning("[{CorrelationId}] Loi gui SignalR (lan {Attempt}/{Max}): {Message}. Thu lai sau {Delay}ms...",
                    corrId, attempt, MaxProcessRetries, ex.Message, delay.TotalMilliseconds);
                await Task.Delay(delay, ct);
            }
        }
    }
}
