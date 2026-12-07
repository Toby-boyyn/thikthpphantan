using Auction.Api.Hubs;
using Microsoft.AspNetCore.SignalR;

namespace Auction.Api.Services;

/// <summary>
/// Dịch vụ xử lý nền (BackgroundService - Bài 6) định kỳ quét các phiên hết giờ trong SQLite,
/// chốt người thắng, phát sự kiện AuctionEnded qua RabbitMQ và SignalR.
/// </summary>
public sealed class AuctionExpirationWorker(
    AuctionStore store,
    RabbitMqPublisher publisher,
    IHubContext<AuctionHub> hub,
    ILogger<AuctionExpirationWorker> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(2));
        while (await timer.WaitForNextTickAsync(stoppingToken))
        {
            var expired = await store.CloseExpiredAsync(stoppingToken);
            foreach (var (auction, ev) in expired)
            {
                logger.LogInformation("[{CorrelationId}] Phien #{Id} ({Product}) het gio -> Winner={Winner}, Gia={Price:N0}",
                    ev.CorrelationId, auction.Id, auction.ProductName, ev.Winner ?? "(khong co)", ev.FinalPrice);

                await publisher.PublishAuctionEndedAsync(ev, stoppingToken);
                await hub.Clients.Group(AuctionHub.GroupName(auction.Id))
                    .SendAsync("AuctionEnded", ev, stoppingToken);
            }
        }
    }
}
