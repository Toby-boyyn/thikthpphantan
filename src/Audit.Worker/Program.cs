using System.Text;
using System.Text.Json;
using Auction.Contracts;
using Microsoft.Data.Sqlite;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

// Audit.Worker (Bài 6 + Bài 7 Pub/Sub + Retry & Dead-Letter Queue):
// - Lắng nghe queue 'auction.audit.queue' bind vào Topic Exchange 'auction.events' (routingKey 'auction.#').
// - Đọc cấu hình từ appsettings.json và biến môi trường (RabbitMQ__HostName, ConnectionStrings__AuditDb).
// - Tự retry kết nối nếu RabbitMQ chưa sẵn sàng khi khởi động.
// - Lưu bền vững vào SQLite (bảng AuditLogs, EventId PRIMARY KEY -> Idempotent Consumer).
// - Retry xử lý lỗi tạm thời (tối đa 3 lần); thông điệp lỗi định dạng hoặc vượt quá số lần thử -> NACK(requeue: false) sang DLQ 'auction.audit.dlq'.

const int maxProcessRetries = 3;

var cfg = LoadConfig();
var hostName = Environment.GetEnvironmentVariable("RabbitMQ__HostName") ?? cfg.HostName;
var port = int.TryParse(Environment.GetEnvironmentVariable("RabbitMQ__Port"), out var p) ? p : cfg.Port;
var userName = Environment.GetEnvironmentVariable("RabbitMQ__UserName") ?? cfg.UserName;
var password = Environment.GetEnvironmentVariable("RabbitMQ__Password") ?? cfg.Password;
var auditConnStr = Environment.GetEnvironmentVariable("ConnectionStrings__AuditDb") ?? cfg.AuditDb;

var dbLock = new SemaphoreSlim(1, 1);
InitializeAuditDb(auditConnStr);

var processedCount = 0;
var duplicateCount = 0;

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };
AppDomain.CurrentDomain.ProcessExit += (_, _) =>
{
    if (!cts.IsCancellationRequested) cts.Cancel();
};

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

// Khai báo Topic Exchange chính và Dead-Letter Exchange
await channel.ExchangeDeclareAsync(ExchangeNames.AuctionEvents, ExchangeType.Topic, durable: true, autoDelete: false, cancellationToken: cts.Token);
await channel.ExchangeDeclareAsync(ExchangeNames.DeadLetter, ExchangeType.Direct, durable: true, autoDelete: false, cancellationToken: cts.Token);

// Khai báo Dead-Letter Queue cho Audit.Worker
await channel.QueueDeclareAsync(QueueNames.AuditDeadLetterQueue, durable: true, exclusive: false, autoDelete: false, cancellationToken: cts.Token);
await channel.QueueBindAsync(QueueNames.AuditDeadLetterQueue, ExchangeNames.DeadLetter, RoutingKeys.AuditDeadLetter, cancellationToken: cts.Token);

// Khai báo Queue chính gắn DLX và bind vào Topic Exchange 'auction.events'
var queueArgs = new Dictionary<string, object?>
{
    ["x-dead-letter-exchange"] = ExchangeNames.DeadLetter,
    ["x-dead-letter-routing-key"] = RoutingKeys.AuditDeadLetter
};
await channel.QueueDeclareAsync(QueueNames.AuditQueue, durable: true, exclusive: false, autoDelete: false, arguments: queueArgs, cancellationToken: cts.Token);
await channel.QueueBindAsync(QueueNames.AuditQueue, ExchangeNames.AuctionEvents, RoutingKeys.AllAuctionEvents, cancellationToken: cts.Token);
await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 10, global: false, cancellationToken: cts.Token);

var consumer = new AsyncEventingBasicConsumer(channel);

consumer.ReceivedAsync += async (_, eventArgs) =>
{
    var eventType = eventArgs.BasicProperties.Type ?? "";
    var corrId = eventArgs.BasicProperties.CorrelationId ?? "no-corr";
    var json = Encoding.UTF8.GetString(eventArgs.Body.Span);

    try
    {
        var (eventId, auctionId, summary) = ParseEvent(eventType, json);

        var inserted = false;
        for (var attempt = 1; attempt <= maxProcessRetries; attempt++)
        {
            try
            {
                await dbLock.WaitAsync(cts.Token);
                try
                {
                    inserted = InsertAuditRecordIdempotent(auditConnStr, eventId, corrId, eventType, auctionId, summary, json);
                }
                finally { dbLock.Release(); }
                break;
            }
            catch (Exception ex) when (attempt < maxProcessRetries && !cts.IsCancellationRequested)
            {
                var delayMs = (int)(300 * Math.Pow(2, attempt - 1));
                Console.WriteLine($"[{DateTimeOffset.Now:HH:mm:ss}] [{corrId}] Loi tam thoi luu SQLite (lan {attempt}/{maxProcessRetries}): {ex.Message}. Thu lai sau {delayMs}ms...");
                await Task.Delay(delayMs, cts.Token);
            }
        }

        if (inserted)
        {
            var total = Interlocked.Increment(ref processedCount);
            Console.WriteLine($"[{DateTimeOffset.Now:HH:mm:ss}] [{corrId}] {summary} -> Da luu SQLite & ACK (Tag={eventArgs.DeliveryTag}, Total={total})");
        }
        else
        {
            var dups = Interlocked.Increment(ref duplicateCount);
            Console.WriteLine($"[{DateTimeOffset.Now:HH:mm:ss}] [{corrId}] Bo qua su kien trung lap EventId={eventId} (idempotent, Dups={dups}) -> ACK");
        }

        await channel.BasicAckAsync(eventArgs.DeliveryTag, multiple: false);
    }
    catch (JsonException ex)
    {
        Console.WriteLine($"[{DateTimeOffset.Now:HH:mm:ss}] [{corrId}] Loi JSON (Tag={eventArgs.DeliveryTag}): {ex.Message} -> NACK sang DLQ '{QueueNames.AuditDeadLetterQueue}'");
        await channel.BasicNackAsync(eventArgs.DeliveryTag, multiple: false, requeue: false);
    }
    catch (NotSupportedException ex)
    {
        Console.WriteLine($"[{DateTimeOffset.Now:HH:mm:ss}] [{corrId}] {ex.Message} -> NACK sang DLQ '{QueueNames.AuditDeadLetterQueue}'");
        await channel.BasicNackAsync(eventArgs.DeliveryTag, multiple: false, requeue: false);
    }
    catch (Exception ex)
    {
        Console.WriteLine($"[{DateTimeOffset.Now:HH:mm:ss}] [{corrId}] Loi luu audit sau {maxProcessRetries} lan thu: {ex.Message} -> NACK sang DLQ '{QueueNames.AuditDeadLetterQueue}'");
        await channel.BasicNackAsync(eventArgs.DeliveryTag, multiple: false, requeue: false);
    }
};

await channel.BasicConsumeAsync(
    queue: QueueNames.AuditQueue,
    autoAck: false,
    consumer: consumer,
    cancellationToken: cts.Token);

Console.WriteLine($"Audit.Worker dang lang nghe queue '{QueueNames.AuditQueue}' (bind '{ExchangeNames.AuctionEvents}' / '{RoutingKeys.AllAuctionEvents}') tai {hostName}:{port}.");
Console.WriteLine($"Dead-Letter Queue: '{QueueNames.AuditDeadLetterQueue}' | CSDL Audit SQLite: {auditConnStr}");
Console.WriteLine("Nhan Ctrl+C de dung worker.");

try { await Task.Delay(Timeout.InfiniteTimeSpan, cts.Token); }
catch (OperationCanceledException)
{
    Console.WriteLine($"[{DateTimeOffset.Now:HH:mm:ss}] Audit.Worker dang dung an toan (Graceful Shutdown)... Da luu {processedCount} su kien, bo qua {duplicateCount} trung lap.");
}

static (string EventId, int AuctionId, string Summary) ParseEvent(string eventType, string json)
{
    if (eventType == EventTypes.BidAccepted)
    {
        var ev = JsonSerializer.Deserialize<BidAcceptedEvent>(json)
                 ?? throw new JsonException("BidAcceptedEvent null");
        return (ev.EventId, ev.AuctionId,
            $"[BID] Phien #{ev.AuctionId} ({ev.ProductName}) | {ev.Bidder} tra {ev.Amount:N0} VND (truoc: {ev.PreviousPrice:N0})");
    }

    if (eventType == EventTypes.AuctionEnded)
    {
        var ev = JsonSerializer.Deserialize<AuctionEndedEvent>(json)
                 ?? throw new JsonException("AuctionEndedEvent null");
        return (ev.EventId, ev.AuctionId,
            $"[END] Phien #{ev.AuctionId} ({ev.ProductName}) KET THUC | Winner={ev.Winner ?? "(khong co)"} | Gia cuoi={ev.FinalPrice:N0} VND ({ev.TotalBids} luot)");
    }

    throw new NotSupportedException($"Su kien khong ho tro '{eventType}'.");
}

static void InitializeAuditDb(string connStr)
{
    var csb = new SqliteConnectionStringBuilder(connStr);
    if (!string.IsNullOrWhiteSpace(csb.DataSource) && csb.DataSource != ":memory:")
    {
        var dir = Path.GetDirectoryName(Path.GetFullPath(csb.DataSource));
        if (!string.IsNullOrEmpty(dir)) Directory.CreateDirectory(dir);
    }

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
