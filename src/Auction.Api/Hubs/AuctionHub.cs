using Microsoft.AspNetCore.SignalR;

namespace Auction.Api.Hubs;

/// <summary>
/// SignalR Hub phát cập nhật thời gian thực cho các Bidder Clients (Bài 3).
/// Mỗi phiên đấu giá dùng một nhóm riêng dạng "auction-{id}".
/// </summary>
public sealed class AuctionHub(ILogger<AuctionHub> logger) : Hub
{
    public static string GroupName(int auctionId) => $"auction-{auctionId}";

    public async Task JoinAuction(int auctionId)
    {
        var group = GroupName(auctionId);
        await Groups.AddToGroupAsync(Context.ConnectionId, group);
        logger.LogInformation("Client {ConnId} tham gia nhom {Group}", Context.ConnectionId, group);
        await Clients.Group(group).SendAsync("SystemMessage",
            $"Nguoi xem [{ShortId(Context.ConnectionId)}] da tham gia theo doi phien #{auctionId}.");
    }

    public async Task LeaveAuction(int auctionId)
    {
        var group = GroupName(auctionId);
        await Groups.RemoveFromGroupAsync(Context.ConnectionId, group);
        await Clients.Group(group).SendAsync("SystemMessage",
            $"Nguoi xem [{ShortId(Context.ConnectionId)}] da roi phien #{auctionId}.");
    }

    public override async Task OnConnectedAsync()
    {
        await Clients.Caller.SendAsync("SystemMessage",
            $"Da ket noi AuctionHub (ConnectionId={ShortId(Context.ConnectionId)}).");
        await base.OnConnectedAsync();
    }

    public override async Task OnDisconnectedAsync(Exception? exception)
    {
        logger.LogInformation("Client {ConnId} ngat ket noi.", Context.ConnectionId);
        await base.OnDisconnectedAsync(exception);
    }

    private static string ShortId(string id) => id.Length > 8 ? id[..8] : id;
}
