using System.Text;
using System.Text.Json;
using Auction.Contracts;
using Microsoft.Data.Sqlite;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

// Audit.Worker (Bài 6 + HUONG-DAN-CHUNG.md):
// - Đọc cấu hình từ appsettings.json và biến môi trường (RabbitMQ__HostName, ConnectionStrings__AuditDb).
// - Tự retry kết nối nếu RabbitMQ chưa sẵn sàng khi khởi động.
// - Lưu bền vững vào SQLite (bảng AuditLogs, EventId PRIMARY KEY -> Idempotent Consumer).
// - Xác nhận ACK/NACK thủ công (autoAck: false).

var cfg = LoadConfig();
var hostName = Environment.GetEnvironmentVariable("RabbitMQ__HostName") ?? cfg.HostName;
var port = int.TryParse(Environment.GetEnvironmentVariable("RabbitMQ__Port"), out var p) ? p : cfg.Port;
var userName = Environment.GetEnvironmentVariable("RabbitMQ__UserName") ?? cfg.UserName;
var password = Environment.GetEnvironmentVariable("RabbitMQ__Password") ?? cfg.Password;
var auditConnStr = Environment.GetEnvironmentVariable("ConnectionStrings__AuditDb") ?? cfg.AuditDb;

var dbLock = new SemaphoreSlim(1, 1);
InitializeAuditDb(auditConnStr);

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

var factory = new ConnectionFactory
{
    HostName = hostName,
    Port = port,
    UserName = userName,
    Password = password,
    AutomaticRecoveryEnabled = true,
    NetworkRecoveryInterval = TimeSpan.FromSeconds(10)
};

// Vòng lặp retry kết nối lúc khởi động để chịu lỗi khi broker bật sau worker (HUONG-DAN-CHUNG.md)
IConnection? connection = null;
while (!cts.IsCancellationRequested && connection is null)
{
    try
    {
        connection = await factory.CreateConnectionAsync(cts.Token);
    }
    catch (Exception ex) when (!cts.IsCancellationRequested)
    {
        Console.WriteLine($"[{DateTimeOffset.Now:HH:mm:ss}] Chua ket noi duoc RabbitMQ tai {hostName}:{port} ({ex.Message}). Thu lai sau 5s...");
        await Task.Delay(TimeSpan.FromSeconds(5), cts.Token);
    }
}
if (connection is null) return;

await using var connDisposable = connection;
await using var channel = await connection.CreateChannelAsync(cancellationToken: cts.Token);

connection.ConnectionShutdownAsync += (_, args) =>
{
    Console.WriteLine($"[{DateTimeOffset.Now:HH:mm:ss}] Mat ket noi RabbitMQ: {args.ReplyText}");
    return Task.CompletedTask;
};
connection.RecoverySucceededAsync += (_, _) =>
{
    Console.WriteLine($"[{DateTimeOffset.Now:HH:mm:ss}] Da khoi phuc ket noi RabbitMQ thanh cong.");
    return Task.CompletedTask;
};

await channel.QueueDeclareAsync(
    queue: QueueNames.AuditQueue,
    durable: true,
    exclusive: false,
    autoDelete: false,
    arguments: null,
    cancellationToken: cts.Token);

var consumer = new AsyncEventingBasicConsumer(channel);

consumer.ReceivedAsync += async (_, eventArgs) =>
{
    var eventType = eventArgs.BasicProperties.Type ?? "";
    var corrId = eventArgs.BasicProperties.CorrelationId ?? "no-corr";
    var json = Encoding.UTF8.GetString(eventArgs.Body.Span);

    try
    {
        string eventId;
        int auctionId;
        string summary;

        if (eventType == EventTypes.BidAccepted)
        {
            var ev = JsonSerializer.Deserialize<BidAcceptedEvent>(json)
                     ?? throw new JsonException("BidAcceptedEvent null");
            eventId = ev.EventId;
            auctionId = ev.AuctionId;
            summary = $"[BID] Phien #{ev.AuctionId} ({ev.ProductName}) | {ev.Bidder} tra {ev.Amount:N0} VND (truoc: {ev.PreviousPrice:N0})";
        }
        else if (eventType == EventTypes.AuctionEnded)
        {
            var ev = JsonSerializer.Deserialize<AuctionEndedEvent>(json)
                     ?? throw new JsonException("AuctionEndedEvent null");
            eventId = ev.EventId;
            auctionId = ev.AuctionId;
            summary = $"[END] Phien #{ev.AuctionId} ({ev.ProductName}) KET THUC | Winner={ev.Winner ?? "(khong co)"} | Gia cuoi={ev.FinalPrice:N0} VND ({ev.TotalBids} luot)";
        }
        else
        {
            Console.WriteLine($"[{DateTimeOffset.Now:HH:mm:ss}] [{corrId}] Su kien khong ho tro '{eventType}' -> NACK(requeue: false)");
            await channel.BasicNackAsync(eventArgs.DeliveryTag, multiple: false, requeue: false);
            return;
        }

        bool inserted;
        await dbLock.WaitAsync();
        try
        {
            inserted = InsertAuditRecordIdempotent(auditConnStr, eventId, corrId, eventType, auctionId, summary, json);
        }
        finally { dbLock.Release(); }

        if (inserted)
            Console.WriteLine($"[{DateTimeOffset.Now:HH:mm:ss}] [{corrId}] {summary} -> Da luu SQLite & ACK (Tag={eventArgs.DeliveryTag})");
        else
            Console.WriteLine($"[{DateTimeOffset.Now:HH:mm:ss}] [{corrId}] Bo qua su kien trung lap EventId={eventId} (idempotent) -> ACK");

        await channel.BasicAckAsync(eventArgs.DeliveryTag, multiple: false);
    }
    catch (JsonException ex)
    {
        Console.WriteLine($"[{DateTimeOffset.Now:HH:mm:ss}] [{corrId}] Loi JSON (Tag={eventArgs.DeliveryTag}): {ex.Message} -> NACK(requeue: false)");
        await channel.BasicNackAsync(eventArgs.DeliveryTag, multiple: false, requeue: false);
    }
    catch (Exception ex)
    {
        Console.WriteLine($"[{DateTimeOffset.Now:HH:mm:ss}] [{corrId}] Loi tam thoi khi luu audit: {ex.Message} -> NACK(requeue: true)");
        await channel.BasicNackAsync(eventArgs.DeliveryTag, multiple: false, requeue: true);
    }
};

await channel.BasicConsumeAsync(
    queue: QueueNames.AuditQueue,
    autoAck: false,
    consumer: consumer,
    cancellationToken: cts.Token);

Console.WriteLine($"Audit.Worker dang lang nghe queue '{QueueNames.AuditQueue}' tai {hostName}:{port}.");
Console.WriteLine($"CSDL Audit SQLite: {auditConnStr}");
Console.WriteLine("Nhan Ctrl+C de dung worker.");

try { await Task.Delay(Timeout.InfiniteTimeSpan, cts.Token); }
catch (OperationCanceledException) { Console.WriteLine("Audit.Worker dang dung..."); }

static void InitializeAuditDb(string connStr)
{
    using var conn = new SqliteConnection(connStr);
    conn.Open();
    using var cmd = conn.CreateCommand();
    cmd.CommandText = """
        PRAGMA journal_mode = WAL;
        CREATE TABLE IF NOT EXISTS AuditLogs (
            EventId       TEXT    PRIMARY KEY,
            CorrelationId TEXT    NOT NULL,
            EventType     TEXT    NOT NULL,
            AuctionId     INTEGER NOT NULL,
            Summary       TEXT    NOT NULL,
            PayloadJson   TEXT    NOT NULL,
            RecordedAt    TEXT    NOT NULL
        );
        """;
    cmd.ExecuteNonQuery();
}

static bool InsertAuditRecordIdempotent(
    string connStr, string eventId, string corrId, string eventType, int auctionId, string summary, string payloadJson)
{
    using var conn = new SqliteConnection(connStr);
    conn.Open();
    using var cmd = conn.CreateCommand();
    cmd.CommandText = """
        INSERT OR IGNORE INTO AuditLogs (EventId, CorrelationId, EventType, AuctionId, Summary, PayloadJson, RecordedAt)
        VALUES ($id, $corr, $type, $aid, $sum, $json, $at);
        """;
    cmd.Parameters.AddWithValue("$id", eventId);
    cmd.Parameters.AddWithValue("$corr", corrId);
    cmd.Parameters.AddWithValue("$type", eventType);
    cmd.Parameters.AddWithValue("$aid", auctionId);
    cmd.Parameters.AddWithValue("$sum", summary);
    cmd.Parameters.AddWithValue("$json", payloadJson);
    cmd.Parameters.AddWithValue("$at", DateTimeOffset.UtcNow.ToString("O"));
    return cmd.ExecuteNonQuery() > 0;
}

static (string HostName, int Port, string UserName, string Password, string AuditDb) LoadConfig()
{
    var path = Path.Combine(AppContext.BaseDirectory, "appsettings.json");
    if (!File.Exists(path)) return ("localhost", 5672, "guest", "guest", "Data Source=audit.db");
    using var doc = JsonDocument.Parse(File.ReadAllText(path));
    var rmq = doc.RootElement.GetProperty("RabbitMQ");
    var db = doc.RootElement.GetProperty("ConnectionStrings").GetProperty("AuditDb").GetString() ?? "Data Source=audit.db";
    return (
        rmq.GetProperty("HostName").GetString() ?? "localhost",
        rmq.GetProperty("Port").GetInt32(),
        rmq.GetProperty("UserName").GetString() ?? "guest",
        rmq.GetProperty("Password").GetString() ?? "guest",
        db);
}
