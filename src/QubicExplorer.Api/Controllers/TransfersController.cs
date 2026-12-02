using Microsoft.AspNetCore.Mvc;
using QubicExplorer.Api.Services;

namespace QubicExplorer.Api.Controllers;

[ApiController]
[Route("api/[controller]")]
public class TransfersController : ControllerBase
{
    private readonly ClickHouseQueryService _queryService;

    public TransfersController(ClickHouseQueryService queryService)
    {
        _queryService = queryService;
    }

    /// <summary>
    /// Get paginated transfers (logs) with optional filters.
    /// </summary>
    /// <param name="page">Page number (1-based)</param>
    /// <param name="limit">Items per page (max 100)</param>
    /// <param name="fromAddress">Filter by source address</param>
    /// <param name="toAddress">Filter by destination address</param>
    /// <param name="type">Filter by single log type (0=QU_TRANSFER, 1=ASSET_ISSUANCE, etc.)</param>
    /// <param name="types">Filter by multiple log types, comma-separated (e.g., "0,1,2")</param>
    /// <param name="minAmount">Minimum amount filter (useful to exclude zero/dust transfers)</param>
    /// <param name="epoch">Filter by epoch (enables partition pruning for faster queries)</param>
    [HttpGet]
    public async Task<IActionResult> GetTransfers(
        [FromQuery] int page = 1,
        [FromQuery] int limit = 20,
        [FromQuery] string? fromAddress = null,
        [FromQuery] string? toAddress = null,
        [FromQuery] byte? type = null,
        [FromQuery] string? types = null,
        [FromQuery] ulong? minAmount = null,
        [FromQuery] uint? epoch = null,
        CancellationToken ct = default)
    {
        if (page < 1) page = 1;
        if (limit < 1 || limit > 100) limit = 20;

        // Deep pagination over the global transfer stream buffers offset+limit rows
        // before the page is reached. Blind paging that deep is a scraper pattern;
        // legitimate deep access narrows by epoch (which enables partition pruning),
        // so the guard is lifted once an epoch is specified.
        const int maxOffset = 10000;
        if (!epoch.HasValue && (long)(page - 1) * limit > maxOffset)
            return BadRequest(new { error = $"Pagination too deep (max offset {maxOffset}). Filter by epoch to page further." });

        // Parse multiple log types if provided
        List<byte>? logTypes = null;
        if (!string.IsNullOrEmpty(types))
        {
            logTypes = types.Split(',')
                .Select(s => byte.TryParse(s.Trim(), out var b) ? b : (byte?)null)
                .Where(b => b.HasValue)
                .Select(b => b!.Value)
                .ToList();
        }

        var result = await _queryService.GetTransfersAsync(page, limit, null, type, minAmount, logTypes, epoch, fromAddress, toAddress, ct);
        return Ok(result);
    }
}
