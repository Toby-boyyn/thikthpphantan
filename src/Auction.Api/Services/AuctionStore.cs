using Auction.Api.Models;
using Auction.Contracts;
using BidValidation.Grpc;
using Microsoft.Data.Sqlite;

namespace Auction.Api.Services;

/// <summary>
/// Kho dữ liệu phiên đấu giá bền vững bằng SQLite (HUONG-DAN-CHUNG.md).
/// Dùng SemaphoreSlim đồng bộ hóa thao tác trả giá để tránh 2 client ghi đè cùng lúc.
/// </summary>
public sealed class AuctionStore
{
    private readonly SemaphoreSlim _gate = new(1, 1);
    private readonly string _connectionString;
    private readonly ILogger<AuctionStore> _logger;

    public AuctionStore(IConfiguration config, ILogger<AuctionStore> logger)
    {
        _connectionString = config.GetConnectionString("AuctionDb") ?? "Data Source=auction.db";
        _logger = logger;
        InitializeDatabase();
    }

    private SqliteConnection OpenConnection()
    {
        var conn = new SqliteConnection(_connectionString);
        conn.Open();
        using var pragma = conn.CreateCommand();
        pragma.CommandText = "PRAGMA foreign_keys = ON; PRAGMA journal_mode = WAL;";
        pragma.ExecuteNonQuery();
        return conn;
    }

    private void InitializeDatabase()
    {
        var csb = new SqliteConnectionStringBuilder(_connectionString);
        if (!string.IsNullOrWhiteSpace(csb.DataSource) && csb.DataSource != ":memory:")
        {
            var dir = Path.GetDirectoryName(Path.GetFullPath(csb.DataSource));
            if (!string.IsNullOrEmpty(dir)) Directory.CreateDirectory(dir);
        }

        using var conn = OpenConnection();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            CREATE TABLE IF NOT EXISTS Auctions (
                Id            INTEGER PRIMARY KEY AUTOINCREMENT,
                ProductName   TEXT    NOT NULL,
                Description   TEXT    NOT NULL,
                StartingPrice INTEGER NOT NULL,
                MinIncrement  INTEGER NOT NULL,
                CurrentPrice  INTEGER NOT NULL,
                HighestBidder TEXT    NULL,
                StartTime     TEXT    NOT NULL,
                EndTime       TEXT    NOT NULL,
                IsClosed      INTEGER NOT NULL DEFAULT 0,
                ClosedAt      TEXT    NULL
            );

            CREATE TABLE IF NOT EXISTS Bids (
                Id        INTEGER PRIMARY KEY AUTOINCREMENT,
                AuctionId INTEGER NOT NULL,
                Bidder    TEXT    NOT NULL,
                Amount    INTEGER NOT NULL,
                PlacedAt  TEXT    NOT NULL,
                FOREIGN KEY (AuctionId) REFERENCES Auctions(Id) ON DELETE CASCADE
            );

            CREATE INDEX IF NOT EXISTS IX_Bids_AuctionId ON Bids(AuctionId);
            """;
        cmd.ExecuteNonQuery();

        // Seed 2 phiên mẫu nếu cơ sở dữ liệu còn trống
        using var countCmd = conn.CreateCommand();
        countCmd.CommandText = "SELECT COUNT(1) FROM Auctions;";
        var count = Convert.ToInt32(countCmd.ExecuteScalar());
        if (count == 0)
        {
            var now = DateTimeOffset.UtcNow;
            InsertAuctionRow(conn, "MacBook Pro M4 14 inch", "May moi 100%, bao hanh chinh hang 12 thang",
                35_000_000, 500_000, now.AddMinutes(-5), now.AddHours(2));
            InsertAuctionRow(conn, "Ban phim co Custom Keychron Q1", "Switch tactile, keycap PBT",
                2_500_000, 100_000, now.AddMinutes(-2), now.AddMinutes(30));
            _logger.LogInformation("Da khoi tao CSDL SQLite va seed 2 phien dau gia mau ({Conn}).", _connectionString);
        }
        else
        {
            _logger.LogInformation("Da ket noi CSDL SQLite ({Conn}) voi {Count} phien hien co.", _connectionString, count);
        }
    }

    private static int InsertAuctionRow(
        SqliteConnection conn, string productName, string description,
        long startingPrice, long minIncrement, DateTimeOffset startTime, DateTimeOffset endTime)
    {
        using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            INSERT INTO Auctions (ProductName, Description, StartingPrice, MinIncrement, CurrentPrice, StartTime, EndTime, IsClosed)
            VALUES ($name, $desc, $start, $inc, $start, $st, $et, 0);
            SELECT last_insert_rowid();
            """;
        cmd.Parameters.AddWithValue("$name", productName);
        cmd.Parameters.AddWithValue("$desc", description);
        cmd.Parameters.AddWithValue("$start", startingPrice);
        cmd.Parameters.AddWithValue("$inc", minIncrement);
        cmd.Parameters.AddWithValue("$st", startTime.ToString("O"));
        cmd.Parameters.AddWithValue("$et", endTime.ToString("O"));
        return Convert.ToInt32(cmd.ExecuteScalar());
    }

    private static AuctionDto ReadAuctionDto(SqliteDataReader r, DateTimeOffset now)
    {
        var id = r.GetInt32(0);
        var name = r.GetString(1);
        var desc = r.GetString(2);
        var startPrice = r.GetInt64(3);
        var minInc = r.GetInt64(4);
        var curPrice = r.GetInt64(5);
        var highest = r.IsDBNull(6) ? null : r.GetString(6);
        var startTime = DateTimeOffset.Parse(r.GetString(7));
        var endTime = DateTimeOffset.Parse(r.GetString(8));
        var isClosed = r.GetInt32(9) != 0;
        var bidCount = r.GetInt32(10);

        var status = (isClosed || now >= endTime) ? "Ended" : (now < startTime ? "Pending" : "Open");
        return new AuctionDto(
            id, name, desc, startPrice, minInc, curPrice, highest,
            status == "Ended" ? highest : null,
            status, startTime, endTime, bidCount);
    }

    public async Task<IReadOnlyList<AuctionDto>> GetAllAsync(string? status, string? keyword, CancellationToken ct)
    {
        await _gate.WaitAsync(ct);
        try
        {
            using var conn = OpenConnection();
            using var cmd = conn.CreateCommand();
            cmd.CommandText = """
                SELECT a.Id, a.ProductName, a.Description, a.StartingPrice, a.MinIncrement,
                       a.CurrentPrice, a.HighestBidder, a.StartTime, a.EndTime, a.IsClosed,
                       (SELECT COUNT(1) FROM Bids b WHERE b.AuctionId = a.Id) AS BidCount
                FROM Auctions a
                ORDER BY a.Id ASC;
                """;
            var now = DateTimeOffset.UtcNow;
            var list = new List<AuctionDto>();
            using var reader = cmd.ExecuteReader();
            while (reader.Read())
                list.Add(ReadAuctionDto(reader, now));

            IEnumerable<AuctionDto> q = list;
            if (!string.IsNullOrWhiteSpace(status))
                q = q.Where(a => string.Equals(a.Status, status.Trim(), StringComparison.OrdinalIgnoreCase));
            if (!string.IsNullOrWhiteSpace(keyword))
                q = q.Where(a => a.ProductName.Contains(keyword.Trim(), StringComparison.OrdinalIgnoreCase));
            return q.ToList();
        }
        finally { _gate.Release(); }
    }

    public async Task<AuctionDto?> GetByIdAsync(int id, CancellationToken ct)
    {
        await _gate.WaitAsync(ct);
        try
        {
            using var conn = OpenConnection();
            return GetByIdInternal(conn, id, DateTimeOffset.UtcNow);
        }
        finally { _gate.Release(); }
    }

    private static AuctionDto? GetByIdInternal(SqliteConnection conn, int id, DateTimeOffset now)
    {
        using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT a.Id, a.ProductName, a.Description, a.StartingPrice, a.MinIncrement,
                   a.CurrentPrice, a.HighestBidder, a.StartTime, a.EndTime, a.IsClosed,
                   (SELECT COUNT(1) FROM Bids b WHERE b.AuctionId = a.Id) AS BidCount
            FROM Auctions a
            WHERE a.Id = $id;
            """;
        cmd.Parameters.AddWithValue("$id", id);
        using var reader = cmd.ExecuteReader();
        return reader.Read() ? ReadAuctionDto(reader, now) : null;
    }

    public async Task<IReadOnlyList<BidDto>?> GetBidsAsync(int auctionId, CancellationToken ct)
    {
        await _gate.WaitAsync(ct);
        try
        {
            using var conn = OpenConnection();
            if (GetByIdInternal(conn, auctionId, DateTimeOffset.UtcNow) is null) return null;

            using var cmd = conn.CreateCommand();
            cmd.CommandText = """
                SELECT Id, AuctionId, Bidder, Amount, PlacedAt
                FROM Bids
                WHERE AuctionId = $aid
                ORDER BY Id DESC;
                """;
            cmd.Parameters.AddWithValue("$aid", auctionId);
            var list = new List<BidDto>();
            using var reader = cmd.ExecuteReader();
            while (reader.Read())
            {
                list.Add(new BidDto(
                    reader.GetInt32(0),
                    reader.GetInt32(1),
                    reader.GetString(2),
                    reader.GetInt64(3),
                    DateTimeOffset.Parse(reader.GetString(4))));
            }
            return list;
        }
        finally { _gate.Release(); }
    }

    public async Task<AuctionDto> CreateAsync(CreateAuctionRequest req, CancellationToken ct)
    {
        await _gate.WaitAsync(ct);
        try
        {
            using var conn = OpenConnection();
            var now = DateTimeOffset.UtcNow;
            var id = InsertAuctionRow(
                conn,
                req.ProductName.Trim(),
                (req.Description ?? "").Trim(),
                req.StartingPrice,
                req.MinIncrement,
                req.StartTime ?? now,
                req.EndTime);
            return GetByIdInternal(conn, id, now)!;
        }
        finally { _gate.Release(); }
    }

    public async Task<(bool Found, BidDto? Bid, AuctionDto? Auction, BidAcceptedEvent? Event, ApiError? Error)>
        PlaceBidAsync(int auctionId, PlaceBidRequest req, GrpcBidValidator validator, string? correlationId, CancellationToken ct)
    {
        await _gate.WaitAsync(ct);
        try
        {
            using var conn = OpenConnection();
            var now = DateTimeOffset.UtcNow;
            var current = GetByIdInternal(conn, auctionId, now);
            if (current is null)
                return (false, null, null, null, new ApiError("AUCTION_NOT_FOUND", $"Khong tim thay phien dau gia #{auctionId}."));

            var grpcReq = new ValidateBidRequest
            {
                AuctionId = current.Id,
                Bidder = req.Bidder?.Trim() ?? "",
                Amount = req.Amount,
                CurrentPrice = current.CurrentPrice,
                MinIncrement = current.MinIncrement,
                HighestBidder = current.HighestBidder ?? "",
                HasBids = current.BidCount > 0,
                StartTimeUnixMs = current.StartTime.ToUnixTimeMilliseconds(),
                EndTimeUnixMs = current.EndTime.ToUnixTimeMilliseconds(),
                IsClosed = current.Status == "Ended"
            };

            var reply = await validator.ValidateAsync(grpcReq, correlationId, ct);
            if (!reply.IsValid)
                return (true, null, null, null, new ApiError(reply.ErrorCode, reply.Message, reply.MinAcceptable));

            using var tx = conn.BeginTransaction();
            var bidder = req.Bidder!.Trim();
            var prevPrice = current.CurrentPrice;

            using var ins = conn.CreateCommand();
            ins.Transaction = tx;
            ins.CommandText = """
                INSERT INTO Bids (AuctionId, Bidder, Amount, PlacedAt)
                VALUES ($aid, $bidder, $amt, $at);
                SELECT last_insert_rowid();
                """;
            ins.Parameters.AddWithValue("$aid", auctionId);
            ins.Parameters.AddWithValue("$bidder", bidder);
            ins.Parameters.AddWithValue("$amt", req.Amount);
            ins.Parameters.AddWithValue("$at", now.ToString("O"));
            var bidId = Convert.ToInt32(ins.ExecuteScalar());

            using var upd = conn.CreateCommand();
            upd.Transaction = tx;
            upd.CommandText = "UPDATE Auctions SET CurrentPrice = $amt, HighestBidder = $bidder WHERE Id = $aid;";
            upd.Parameters.AddWithValue("$amt", req.Amount);
            upd.Parameters.AddWithValue("$bidder", bidder);
            upd.Parameters.AddWithValue("$aid", auctionId);
            upd.ExecuteNonQuery();

            tx.Commit();

            var bid = new BidDto(bidId, auctionId, bidder, req.Amount, now);
            var updated = GetByIdInternal(conn, auctionId, now)!;
            var ev = new BidAcceptedEvent(
                EventId: $"BID-{auctionId}-{bidId}-{Guid.NewGuid():N}",
                CorrelationId: correlationId ?? $"corr-{Guid.NewGuid():N}"[..17],
                AuctionId: auctionId,
                ProductName: updated.ProductName,
                BidId: bidId,
                Bidder: bidder,
                Amount: req.Amount,
                PreviousPrice: prevPrice,
                PlacedAt: now);

            return (true, bid, updated, ev, null);
        }
        finally { _gate.Release(); }
    }

    public async Task<(bool Found, bool AlreadyClosed, AuctionDto? Auction, AuctionEndedEvent? Event)>
        CloseAsync(int auctionId, string? correlationId, CancellationToken ct)
    {
        await _gate.WaitAsync(ct);
        try
        {
            using var conn = OpenConnection();
            var now = DateTimeOffset.UtcNow;

            using var q = conn.CreateCommand();
            q.CommandText = "SELECT IsClosed FROM Auctions WHERE Id = $id;";
            q.Parameters.AddWithValue("$id", auctionId);
            var raw = q.ExecuteScalar();
            if (raw is null) return (false, false, null, null);
            if (Convert.ToInt32(raw) != 0)
                return (true, true, GetByIdInternal(conn, auctionId, now), null);

            using var upd = conn.CreateCommand();
            upd.CommandText = "UPDATE Auctions SET IsClosed = 1, ClosedAt = $at WHERE Id = $id;";
            upd.Parameters.AddWithValue("$at", now.ToString("O"));
            upd.Parameters.AddWithValue("$id", auctionId);
            upd.ExecuteNonQuery();

            var updated = GetByIdInternal(conn, auctionId, now)!;
            var ev = new AuctionEndedEvent(
                EventId: $"END-{updated.Id}-{Guid.NewGuid():N}",
                CorrelationId: correlationId ?? $"corr-{Guid.NewGuid():N}"[..17],
                AuctionId: updated.Id,
                ProductName: updated.ProductName,
                Winner: updated.HighestBidder,
                FinalPrice: updated.CurrentPrice,
                TotalBids: updated.BidCount,
                EndedAt: now);
            return (true, false, updated, ev);
        }
        finally { _gate.Release(); }
    }

    public async Task<List<(AuctionDto Auction, AuctionEndedEvent Event)>> CloseExpiredAsync(CancellationToken ct)
    {
        await _gate.WaitAsync(ct);
        try
        {
            using var conn = OpenConnection();
            var now = DateTimeOffset.UtcNow;
            var expiredIds = new List<int>();

            using (var sel = conn.CreateCommand())
            {
                sel.CommandText = "SELECT Id, EndTime FROM Auctions WHERE IsClosed = 0;";
                using var r = sel.ExecuteReader();
                while (r.Read())
                {
                    if (now >= DateTimeOffset.Parse(r.GetString(1)))
                        expiredIds.Add(r.GetInt32(0));
                }
            }

            var closed = new List<(AuctionDto, AuctionEndedEvent)>();
            foreach (var aid in expiredIds)
            {
                using var upd = conn.CreateCommand();
                upd.CommandText = "UPDATE Auctions SET IsClosed = 1, ClosedAt = $at WHERE Id = $id;";
                upd.Parameters.AddWithValue("$at", now.ToString("O"));
                upd.Parameters.AddWithValue("$id", aid);
                upd.ExecuteNonQuery();

                var dto = GetByIdInternal(conn, aid, now)!;
                var ev = new AuctionEndedEvent(
                    EventId: $"END-{dto.Id}-{Guid.NewGuid():N}",
                    CorrelationId: $"exp-{dto.Id}-{Guid.NewGuid():N}"[..17],
                    AuctionId: dto.Id,
                    ProductName: dto.ProductName,
                    Winner: dto.HighestBidder,
                    FinalPrice: dto.CurrentPrice,
                    TotalBids: dto.BidCount,
                    EndedAt: now);
                closed.Add((dto, ev));
            }
            return closed;
        }
        finally { _gate.Release(); }
    }
}
