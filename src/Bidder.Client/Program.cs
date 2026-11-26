using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.AspNetCore.SignalR.Client;

// Bidder.Client (Bài 2 REST HttpClient + Bài 3 SignalR HubConnection + Bài 4 GraphQL Client)
// Dùng:
//   dotnet run --project src/Bidder.Client -- http://localhost:5100
//   dotnet run --project src/Bidder.Client -- http://localhost:5100 --demo
var baseUrl = args.FirstOrDefault(a => a.StartsWith("http", StringComparison.OrdinalIgnoreCase))
              ?? Environment.GetEnvironmentVariable("AUCTION_API_URL")
              ?? "http://localhost:5100";
var isDemo = args.Any(a => a.Equals("--demo", StringComparison.OrdinalIgnoreCase));

using var http = new HttpClient { BaseAddress = new Uri(baseUrl) };
var jsonOpts = new JsonSerializerOptions(JsonSerializerDefaults.Web) { WriteIndented = true };

int? joinedAuctionId = null;

await using var hub = new HubConnectionBuilder()
    .WithUrl($"{baseUrl.TrimEnd('/')}/hubs/auction")
    .WithAutomaticReconnect()
    .Build();

hub.On<string>("SystemMessage", msg =>
    Console.WriteLine($"[SignalR/System] {msg}"));

hub.On<BidAcceptedDto>("BidAccepted", ev =>
    Console.WriteLine($"[SignalR/BidAccepted] Phien #{ev.AuctionId} ({ev.ProductName}): {ev.Bidder} tra {ev.Amount:N0} VND (cu: {ev.PreviousPrice:N0})"));

hub.On<AuctionEndedDto>("AuctionEnded", ev =>
    Console.WriteLine($"[SignalR/AuctionEnded] Phien #{ev.AuctionId} ({ev.ProductName}) KET THUC! Nguoi thang: {ev.Winner ?? "(khong co)"} | Gia cuoi: {ev.FinalPrice:N0} VND"));

hub.Reconnecting += ex =>
{
    Console.WriteLine($"[SignalR] Dang thu ket noi lai... ({ex?.Message})");
    return Task.CompletedTask;
};

hub.Reconnected += async _ =>
{
    Console.WriteLine("[SignalR] Da ket noi lai thanh cong.");
    if (joinedAuctionId is int aid)
        await hub.InvokeAsync("JoinAuction", aid);
};

hub.Closed += ex =>
{
    Console.WriteLine($"[SignalR] Ket noi da dong. ({ex?.Message})");
    return Task.CompletedTask;
};

await hub.StartAsync();
Console.WriteLine($"Da ket noi Auction.Api tai {baseUrl}");

if (isDemo)
{
    await RunDemoAsync();
    return;
}

Console.Write("Nhap ten nguoi tham gia (VD: Minh): ");
var bidderName = Console.ReadLine()?.Trim();
if (string.IsNullOrWhiteSpace(bidderName)) bidderName = "Bidder1";

while (true)
{
    Console.WriteLine();
    Console.WriteLine("=== MENU DAU GIA TRUC TUYEN (BAI 1 - BAI 4) ===");
    Console.WriteLine("1. Xem danh sach phien (REST: GET /auctions)");
    Console.WriteLine("2. Tao phien dau gia moi (REST: POST /auctions)");
    Console.WriteLine("3. Theo doi 1 phien realtime (SignalR: JoinAuction)");
    Console.WriteLine("4. Tra gia cho 1 phien (REST: POST /auctions/{id}/bids)");
    Console.WriteLine("5. Xem lich su tra gia (REST: GET /auctions/{id}/bids)");
    Console.WriteLine("6. Dong phien & xem nguoi thang (REST: POST /auctions/{id}/close)");
    Console.WriteLine("7. Truy van linh hoat bang GraphQL (POST /graphql)");
    Console.WriteLine("0. Thoat");
    Console.Write("Chon: ");
    var choice = Console.ReadLine()?.Trim();

    if (choice == "0") break;

    switch (choice)
    {
        case "1":
            var list = await http.GetFromJsonAsync<List<AuctionDto>>("/auctions", jsonOpts);
            foreach (var a in list ?? [])
                Console.WriteLine($"  #{a.Id} | {a.ProductName} | Gia: {a.CurrentPrice:N0} | Buoc: {a.MinIncrement:N0} | Cao nhat: {a.HighestBidder ?? "-"} | Trang thai: {a.Status}");
            break;

        case "2":
            Console.Write("Ten san pham: ");
            var name = Console.ReadLine() ?? "";
            Console.Write("Gia khoi diem (VND): ");
            long.TryParse(Console.ReadLine(), out var startPrice);
            Console.Write("Buoc gia toi thieu (VND): ");
            long.TryParse(Console.ReadLine(), out var step);
            Console.Write("Thoi luong (phut, mac dinh 15): ");
            if (!int.TryParse(Console.ReadLine(), out var mins) || mins <= 0) mins = 15;

            var createResp = await http.PostAsJsonAsync("/auctions", new
            {
                productName = name,
                description = "Tao tu Bidder.Client",
                startingPrice = startPrice,
                minIncrement = step,
                startTime = DateTimeOffset.UtcNow,
                endTime = DateTimeOffset.UtcNow.AddMinutes(mins)
            });
            Console.WriteLine($"HTTP {(int)createResp.StatusCode}: {await createResp.Content.ReadAsStringAsync()}");
            break;

        case "3":
            Console.Write("Nhap Auction ID muon theo doi: ");
            if (int.TryParse(Console.ReadLine(), out var jid))
            {
                if (joinedAuctionId is int oldId) await hub.InvokeAsync("LeaveAuction", oldId);
                await hub.InvokeAsync("JoinAuction", jid);
                joinedAuctionId = jid;
            }
            break;

        case "4":
            Console.Write("Nhap Auction ID: ");
            int.TryParse(Console.ReadLine(), out var bidAid);
            Console.Write("Nhap so tien tra gia (VND): ");
            long.TryParse(Console.ReadLine(), out var amount);
            var bidResp = await http.PostAsJsonAsync($"/auctions/{bidAid}/bids", new { bidder = bidderName, amount });
            Console.WriteLine($"HTTP {(int)bidResp.StatusCode}: {await bidResp.Content.ReadAsStringAsync()}");
            break;

        case "5":
            Console.Write("Nhap Auction ID: ");
            int.TryParse(Console.ReadLine(), out var histId);
            var bids = await http.GetFromJsonAsync<List<BidDto>>($"/auctions/{histId}/bids", jsonOpts);
            foreach (var b in bids ?? [])
                Console.WriteLine($"  Bid #{b.Id}: {b.Bidder} - {b.Amount:N0} VND luc {b.PlacedAt:HH:mm:ss}");
            break;

        case "6":
            Console.Write("Nhap Auction ID can dong: ");
            int.TryParse(Console.ReadLine(), out var cid);
            var closeResp = await http.PostAsync($"/auctions/{cid}/close", null);
            Console.WriteLine($"HTTP {(int)closeResp.StatusCode}: {await closeResp.Content.ReadAsStringAsync()}");
            break;

        case "7":
            Console.Write("Nhap cac truong muon lay (VD: id productName currentPrice status): ");
            var flds = Console.ReadLine()?.Trim();
            if (string.IsNullOrWhiteSpace(flds)) flds = "id productName currentPrice status";
            await SendGraphqlAsync("Truy van tuy chon", $"{{ auctions {{ {flds} }} }}");
            break;
    }
}

async Task SendGraphqlAsync(string title, string query)
{
    Console.WriteLine($"\n--- [GraphQL] {title} ---");
    var resp = await http.PostAsJsonAsync("/graphql", new { query });
    var body = await resp.Content.ReadFromJsonAsync<GraphqlClientResponse>(jsonOpts);
    Console.WriteLine($"HTTP {(int)resp.StatusCode} {resp.StatusCode}");
    if (body?.Errors is { Length: > 0 })
        Console.WriteLine($"Errors: {string.Join("; ", body.Errors)}");
    else if (body?.Data is not null)
        Console.WriteLine(JsonSerializer.Serialize(body.Data, jsonOpts));
}

async Task RunDemoAsync()
{
    Console.WriteLine("\n--- [DEMO 1 - Bai 2 REST] GET /auctions ---");
    var initial = await http.GetFromJsonAsync<List<AuctionDto>>("/auctions", jsonOpts);
    Console.WriteLine($"Co {initial?.Count ?? 0} phien mau.");

    Console.WriteLine("\n--- [DEMO 2 - Bai 2 REST] POST /auctions ---");
    var createResp = await http.PostAsJsonAsync("/auctions", new
    {
        productName = "iPhone 17 Pro Max 256GB",
        description = "Demo kich ban dau gia Bai 1 - Bai 4",
        startingPrice = 30_000_000L,
        minIncrement = 500_000L,
        startTime = DateTimeOffset.UtcNow.AddSeconds(-5),
        endTime = DateTimeOffset.UtcNow.AddMinutes(10)
    });
    Console.WriteLine($"Status: {(int)createResp.StatusCode} {createResp.StatusCode} | Location: {createResp.Headers.Location}");
    var created = await createResp.Content.ReadFromJsonAsync<AuctionDto>(jsonOpts);
    var aid = created!.Id;

    Console.WriteLine($"\n--- [DEMO 3 - Bai 3 SignalR] JoinAuction({aid}) ---");
    await hub.InvokeAsync("JoinAuction", aid);
    joinedAuctionId = aid;
    await Task.Delay(300);

    Console.WriteLine($"\n--- [DEMO 4 - Bai 2 Validation] POST /auctions/{aid}/bids (gia thap -> 400) ---");
    var badBid = await http.PostAsJsonAsync($"/auctions/{aid}/bids", new { bidder = "An", amount = 25_000_000L });
    Console.WriteLine($"Status: {(int)badBid.StatusCode} | Body: {await badBid.Content.ReadAsStringAsync()}");

    Console.WriteLine($"\n--- [DEMO 5 - Bai 2+3] An tra 30,000,000 -> 201 + SignalR ---");
    var ok1 = await http.PostAsJsonAsync($"/auctions/{aid}/bids", new { bidder = "An", amount = 30_000_000L });
    Console.WriteLine($"Status: {(int)ok1.StatusCode}");
    await Task.Delay(300);

    Console.WriteLine($"\n--- [DEMO 6 - Bai 2+3] Binh tra 30,600,000 -> 201 + SignalR ---");
    var ok2 = await http.PostAsJsonAsync($"/auctions/{aid}/bids", new { bidder = "Binh", amount = 30_600_000L });
    Console.WriteLine($"Status: {(int)ok2.StatusCode}");
    await Task.Delay(300);

    Console.WriteLine($"\n--- [DEMO 7 - Bai 2] GET /auctions/{aid}/bids ---");
    var hist = await http.GetFromJsonAsync<List<BidDto>>($"/auctions/{aid}/bids", jsonOpts);
    foreach (var b in hist ?? [])
        Console.WriteLine($"  Bid #{b.Id}: {b.Bidder} - {b.Amount:N0} VND");

    Console.WriteLine($"\n--- [DEMO 8 - Bai 2+3] POST /auctions/{aid}/close ---");
    var closeResp = await http.PostAsync($"/auctions/{aid}/close", null);
    Console.WriteLine($"Status: {(int)closeResp.StatusCode}");
    await Task.Delay(300);

    // Bài 4: GraphQL chọn trường linh hoạt + kiểm thử trường không hợp lệ
    await SendGraphqlAsync("Truy van A (chi lay id, productName, currentPrice, winner)",
        "{ auctions { id productName currentPrice winner status } }");
    await SendGraphqlAsync("Truy van B (co y chon truong sai 'secretKey' -> 400)",
        "{ auctions { id secretKey } }");
}

sealed record AuctionDto(
    int Id, string ProductName, string Description, long StartingPrice, long MinIncrement,
    long CurrentPrice, string? HighestBidder, string? Winner, string Status,
    DateTimeOffset StartTime, DateTimeOffset EndTime, int BidCount);

sealed record BidDto(int Id, int AuctionId, string Bidder, long Amount, DateTimeOffset PlacedAt);

sealed record BidAcceptedDto(
    int AuctionId, string ProductName, int BidId,
    string Bidder, long Amount, long PreviousPrice, DateTimeOffset PlacedAt);

sealed record AuctionEndedDto(
    int AuctionId, string ProductName, string? Winner,
    long FinalPrice, int TotalBids, DateTimeOffset EndedAt);

sealed record GraphqlClientResponse(JsonElement? Data, string[]? Errors);
