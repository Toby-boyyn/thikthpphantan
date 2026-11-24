using System.Text.RegularExpressions;
using Auction.Api.Models;

namespace Auction.Api.Services;

public sealed record GraphqlRequest(string Query);

public sealed class GraphqlResponse
{
    public Dictionary<string, object?>? Data { get; init; }
    public string[]? Errors { get; init; }
    public bool HasErrors => Errors is { Length: > 0 };

    public static GraphqlResponse FromData(Dictionary<string, object?> data) => new() { Data = data };
    public static GraphqlResponse FromError(params string[] errors) => new() { Errors = errors };
}

/// <summary>
/// Bộ xử lý truy vấn kiểu GraphQL cho danh sách phiên đấu giá (Bài 4 - theo Thực hành 4.2 BookCatalog).
/// Cho phép Client chọn đúng các trường cần lấy trên endpoint POST /graphql.
/// Ví dụ: { auctions { id productName currentPrice status winner } }
/// </summary>
public static partial class AuctionGraphqlEngine
{
    private static readonly HashSet<string> SupportedFields = new(StringComparer.Ordinal)
    {
        "id", "productName", "description", "startingPrice", "minIncrement",
        "currentPrice", "highestBidder", "winner", "status", "startTime", "endTime", "bidCount"
    };

    public static List<string> ParseAuctionFields(string query)
    {
        var normalized = WhitespaceRegex().Replace(query, " ").Trim();
        var match = AuctionsBlockRegex().Match(normalized);
        if (!match.Success) return [];

        return match.Groups[1].Value
            .Split([' ', '\t', '\r', '\n', ','], StringSplitOptions.RemoveEmptyEntries)
            .Distinct(StringComparer.Ordinal)
            .ToList();
    }

    public static Dictionary<string, object?> ShapeAuction(AuctionDto a, IReadOnlyList<string> fields)
    {
        var shaped = new Dictionary<string, object?>(StringComparer.Ordinal);
        foreach (var f in fields)
        {
            shaped[f] = f switch
            {
                "id" => a.Id,
                "productName" => a.ProductName,
                "description" => a.Description,
                "startingPrice" => a.StartingPrice,
                "minIncrement" => a.MinIncrement,
                "currentPrice" => a.CurrentPrice,
                "highestBidder" => a.HighestBidder,
                "winner" => a.Winner,
                "status" => a.Status,
                "startTime" => a.StartTime,
                "endTime" => a.EndTime,
                "bidCount" => a.BidCount,
                _ => null
            };
        }
        return shaped;
    }

    public static GraphqlResponse ExecuteQuery(string? query, IReadOnlyList<AuctionDto> auctions)
    {
        if (string.IsNullOrWhiteSpace(query))
            return GraphqlResponse.FromError("Truy van GraphQL khong duoc de trong.");

        var fields = ParseAuctionFields(query);
        if (fields.Count == 0)
            return GraphqlResponse.FromError("Cu phap khong hop le. Dung dang: { auctions { id productName currentPrice status } }");

        var invalid = fields.Where(f => !SupportedFields.Contains(f)).ToArray();
        if (invalid.Length > 0)
            return GraphqlResponse.FromError($"Truong khong duoc ho tro: {string.Join(", ", invalid)}.");

        var list = auctions.Select(a => ShapeAuction(a, fields)).ToList();
        return GraphqlResponse.FromData(new Dictionary<string, object?> { ["auctions"] = list });
    }

    [GeneratedRegex(@"\s+")]
    private static partial Regex WhitespaceRegex();

    [GeneratedRegex(@"auctions\s*\{\s*([^{}]+?)\s*\}")]
    private static partial Regex AuctionsBlockRegex();
}
