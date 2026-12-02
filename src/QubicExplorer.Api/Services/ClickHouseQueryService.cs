using System.Data;
using System.Numerics;
using System.Text;
using System.Text.Json;
using ClickHouse.Client.ADO;
using Microsoft.Extensions.Options;
using Qubic.Core;
using QubicExplorer.Shared.Configuration;
using QubicExplorer.Shared.Constants;
using QubicExplorer.Shared.DTOs;
using QubicExplorer.Shared.Services;

namespace QubicExplorer.Api.Services;

public class ClickHouseQueryService : IDisposable
{
    private readonly ClickHouseConnection _connection;
    private readonly ILogger<ClickHouseQueryService> _logger;
    private readonly AddressLabelService _labelService;
    private bool _disposed;

    public ClickHouseQueryService(
        IOptions<ClickHouseOptions> options,
        ILogger<ClickHouseQueryService> logger,
        AddressLabelService labelService)
    {
        _logger = logger;
        _labelService = labelService;
        _connection = new ClickHouseConnection(options.Value.ConnectionString);
        _connection.Open();
    }

    /// <summary>
    /// Safely convert ClickHouse values that may be BigInteger (from UInt128/Int128 type promotion)
    /// </summary>
    private static ulong ToUInt64(object value) =>
        value is BigInteger bi ? (ulong)bi : Convert.ToUInt64(value);

    private static decimal ToDecimal(object value) =>
        value is BigInteger bi ? (decimal)bi : Convert.ToDecimal(value);

    // --- DTO construction helpers (eliminate duplication across query methods) ---

    private static TickDto ReadTickDto(System.Data.Common.DbDataReader reader) => new(
        reader.GetFieldValue<ulong>(0),
        reader.GetFieldValue<uint>(1),
        reader.GetDateTime(2),
        Convert.ToUInt32(reader.GetValue(3)),
        Convert.ToUInt32(reader.GetValue(4)),
        reader.GetFieldValue<byte>(5) != 0
    );

    private static TransactionDto ReadTransactionDto(System.Data.Common.DbDataReader reader)
    {
        var inputType = reader.GetFieldValue<ushort>(6);
        var toAddr = reader.GetString(4);
        var isCoreTx = string.Equals(toAddr, AddressLabelService.BurnAddress, StringComparison.OrdinalIgnoreCase);
        return new TransactionDto(
            reader.GetString(0),
            reader.GetFieldValue<ulong>(1),
            reader.GetFieldValue<uint>(2),
            reader.GetString(3),
            toAddr,
            reader.GetFieldValue<ulong>(5),
            inputType,
            isCoreTx && CoreTransactionInputTypes.IsKnownType(inputType) ? CoreTransactionInputTypes.GetDisplayName(inputType) : null,
            reader.GetFieldValue<byte>(7) == 1,
            reader.GetDateTime(8)
        );
    }

    private static TransferDto ReadTransferDto(System.Data.Common.DbDataReader reader)
    {
        var logType = reader.GetFieldValue<byte>(3);
        return new TransferDto(
            reader.GetFieldValue<ulong>(0),
            reader.GetFieldValue<uint>(1),
            reader.GetFieldValue<uint>(2),
            logType,
            LogTypes.GetName(logType),
            reader.IsDBNull(4) ? null : reader.GetString(4),
            reader.IsDBNull(5) ? "" : reader.GetString(5),
            reader.IsDBNull(6) ? "" : reader.GetString(6),
            reader.GetFieldValue<ulong>(7),
            reader.IsDBNull(8) ? null : reader.GetString(8),
            reader.GetDateTime(9)
        );
    }

    /// <summary>
    /// Reads a LogDto from a reader with columns: tick_number, log_id, log_type, tx_hash, source_address, dest_address, amount, asset_name, timestamp
    /// </summary>
    private static LogDto ReadLogDto(System.Data.Common.DbDataReader reader)
    {
        var logType = reader.GetFieldValue<byte>(2);
        return new LogDto(
            reader.GetFieldValue<ulong>(0),
            reader.GetFieldValue<uint>(1),
            logType,
            LogTypes.GetName(logType),
            reader.IsDBNull(3) ? null : reader.GetString(3),
            reader.IsDBNull(4) ? null : reader.GetString(4),
            reader.IsDBNull(5) ? null : reader.GetString(5),
            reader.GetFieldValue<ulong>(6),
            reader.IsDBNull(7) ? null : reader.GetString(7),
            reader.GetDateTime(8)
        );
    }

    private static string BuildDateRangeWhereClause(DateTime? from, DateTime? to, string column = "snapshot_at")
    {
        var conditions = new List<string>();
        if (from.HasValue)
            conditions.Add($"{column} >= '{from.Value:yyyy-MM-dd HH:mm:ss}'");
        if (to.HasValue)
            conditions.Add($"{column} <= '{to.Value:yyyy-MM-dd HH:mm:ss}'");
        return conditions.Count > 0 ? "WHERE " + string.Join(" AND ", conditions) : "";
    }

    public async Task<PaginatedResponse<TickDto>> GetTicksAsync(int page, int limit, CancellationToken ct = default)
    {
        var offset = (page - 1) * limit;

        await using var countCmd = _connection.CreateCommand();
        countCmd.CommandText = "SELECT count() FROM ticks";
        var totalCount = Convert.ToInt64(await countCmd.ExecuteScalarAsync(ct));

        // Use stored tx/log counts directly — they are populated by the indexer.
        // Fallback to 0 if not set (legacy ticks before counts were tracked).
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            SELECT
                tick_number,
                epoch,
                timestamp,
                tx_count,
                log_count,
                is_empty
            FROM ticks
            ORDER BY tick_number DESC
            LIMIT {{lim:UInt32}} OFFSET {{off:UInt32}}";
        AddParam(cmd, "lim", (uint)limit);
        AddParam(cmd, "off", (uint)offset);

        var items = new List<TickDto>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            items.Add(ReadTickDto(reader));
        }

        return new PaginatedResponse<TickDto>(
            items, page, limit, totalCount, (int)Math.Ceiling((double)totalCount / limit));
    }

    public async Task<TickDetailDto?> GetTickByNumberAsync(ulong tickNumber, CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            SELECT
                t.tick_number,
                t.epoch,
                t.timestamp,
                -- Trust the stored counts. The cross-check keeps these accurate
                -- (refetches any tick where counts diverge from the actual rows),
                -- so an expensive fallback scan is no longer warranted — and the
                -- previous correlated-subquery fallback isn't supported on CH 24.1.
                t.tx_count  as tx_count,
                t.log_count as log_count,
                t.is_empty
            FROM ticks t
            WHERE t.tick_number = {{tick:UInt64}}";
        AddParam(cmd, "tick", tickNumber);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
            return null;

        var tick = ReadTickDto(reader);

        var transactions = (PaginatedResponse<TransactionDto>)await GetTransactionsByTickPagedAsync(tickNumber, 1, 1000, ct: ct);

        return new TickDetailDto(
            tick.TickNumber, tick.Epoch, tick.Timestamp,
            tick.TxCount, tick.LogCount, tick.IsEmpty, transactions.Items);
    }

    public record TickAvailability(bool Exists, ulong LatestTick, ulong? NextAvailable);

    public record IndexerFrontier(
        ulong HeadTick,
        ulong SafeTick,
        uint HeadEpoch,
        ulong HeadTransactionTick,
        ulong HeadLogTick,
        ulong CrossCheckLastTick);

    /// <summary>
    /// Frontier across the core indexed tables plus the cross-check watermark.
    /// <para><c>headTick</c> is the highest tick the ticks table knows about.</para>
    /// <para><c>safeTick</c> is the last tick the TickCrossCheckService has
    /// verified against Bob's RPC — every tick at or below it has been
    /// rule-checked and refetched if needed. Clients should bound classification
    /// queries by safeTick to avoid reading rows that may still be incomplete
    /// or have the wrong <c>is_empty</c> flag.</para>
    /// </summary>
    public async Task<IndexerFrontier> GetIndexerFrontierAsync(CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"
            SELECT
                (SELECT max(tick_number) FROM ticks)        AS head_tick,
                (SELECT max(tick_number) FROM transactions) AS head_tx_tick,
                (SELECT max(tick_number) FROM logs)         AS head_log_tick,
                (SELECT max(epoch)       FROM ticks)        AS head_epoch,
                (SELECT toUInt64OrZero(value) FROM indexer_state FINAL
                 WHERE key = 'crosscheck_last_tick')        AS crosscheck_tick";
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
            return new IndexerFrontier(0, 0, 0, 0, 0, 0);

        var headTick      = reader.IsDBNull(0) ? 0UL : reader.GetFieldValue<ulong>(0);
        var headTxTick    = reader.IsDBNull(1) ? 0UL : reader.GetFieldValue<ulong>(1);
        var headLogTick   = reader.IsDBNull(2) ? 0UL : reader.GetFieldValue<ulong>(2);
        var headEpoch     = reader.IsDBNull(3) ? 0u  : reader.GetFieldValue<uint>(3);
        var crossCheckTick= reader.IsDBNull(4) ? 0UL : reader.GetFieldValue<ulong>(4);
        // safeTick = the watermark up to which cross-check has run. Cap it at
        // headTick so an over-eager state row can never exceed actual data.
        var safeTick      = Math.Min(crossCheckTick, headTick);
        return new IndexerFrontier(headTick, safeTick, headEpoch, headTxTick, headLogTick, crossCheckTick);
    }

    public async Task<TickAvailability> GetTickAvailabilityAsync(ulong tickNumber, CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"
            SELECT
                (SELECT count() FROM ticks WHERE tick_number = {tick:UInt64}) AS tick_exists,
                (SELECT max(tick_number) FROM ticks) AS latest_tick,
                (SELECT min(tick_number) FROM ticks WHERE tick_number > {tick:UInt64}) AS next_available";
        AddParam(cmd, "tick", tickNumber);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
            return new TickAvailability(false, 0, null);

        var exists = Convert.ToUInt64(reader.GetValue(0)) > 0;
        var latest = reader.IsDBNull(1) ? 0UL : reader.GetFieldValue<ulong>(1);
        var next = reader.IsDBNull(2) ? (ulong?)null : reader.GetFieldValue<ulong>(2);
        return new TickAvailability(exists, latest, next);
    }

    public async Task<object> GetTransactionsByTickPagedAsync(
        ulong tickNumber, int page, int limit, string? address = null, string? direction = null,
        ulong? minAmount = null, bool? executed = null, int? inputType = null,
        string? toAddress = null, bool coreOnly = false, bool detailed = false,
        bool skipCount = false,
        CancellationToken ct = default)
    {
        var offset = (page - 1) * limit;
        var conditions = new List<string> { $"tick_number = {{tick:UInt64}}" };

        // Build filter conditions
        if (!string.IsNullOrEmpty(address))
        {
            if (direction == "from")
                conditions.Add($"from_address = {{addr:String}}");
            else if (direction == "to")
                conditions.Add($"to_address = {{addr:String}}");
            else
                conditions.Add($"(from_address = {{addr:String}} OR to_address = {{addr:String}})");
        }
        if (minAmount.HasValue)
            conditions.Add($"amount >= {{minAmt:UInt64}}");
        if (executed.HasValue)
            conditions.Add($"executed = {{exec:UInt8}}");
        if (inputType.HasValue)
            conditions.Add($"input_type = {{inputType:UInt16}}");
        if (!string.IsNullOrEmpty(toAddress))
            conditions.Add($"to_address = {{toAddr:String}}");
        if (coreOnly)
            conditions.Add($"to_address = {{burnAddr:String}}");

        var whereClause = string.Join(" AND ", conditions);

        void AddFilterParams(System.Data.Common.DbCommand c)
        {
            AddParam(c, "tick", tickNumber);
            if (!string.IsNullOrEmpty(address))
                AddParam(c, "addr", address);
            if (minAmount.HasValue)
                AddParam(c, "minAmt", minAmount.Value);
            if (executed.HasValue)
                AddParam(c, "exec", (byte)(executed.Value ? 1 : 0));
            if (inputType.HasValue)
                AddParam(c, "inputType", (ushort)inputType.Value);
            if (!string.IsNullOrEmpty(toAddress))
                AddParam(c, "toAddr", toAddress);
            if (coreOnly)
                AddParam(c, "burnAddr", AddressLabelService.BurnAddress);
        }

        // Get total count (skipped when skipCount=true for speed)
        long totalCount;
        if (skipCount)
        {
            totalCount = -1;
        }
        else
        {
            await using var countCmd = _connection.CreateCommand();
            countCmd.CommandText = $"SELECT count() FROM transactions WHERE {whereClause}";
            AddFilterParams(countCmd);
            totalCount = Convert.ToInt64(await countCmd.ExecuteScalarAsync(ct));
        }

        var columns = detailed
            ? "hash, tick_number, epoch, from_address, to_address, amount, input_type, input_data, executed, timestamp, log_id_from, log_id_length"
            : "hash, tick_number, epoch, from_address, to_address, amount, input_type, executed, timestamp";

        // When skipping count, fetch limit+1 rows to probe for next page
        var fetchLimit = skipCount ? limit + 1 : limit;

        // Get paginated items
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            SELECT {columns}
            FROM transactions
            WHERE {whereClause}
            ORDER BY hash
            LIMIT {{lim:UInt32}} OFFSET {{off:UInt32}}";
        AddFilterParams(cmd);
        AddParam(cmd, "lim", (uint)fetchLimit);
        AddParam(cmd, "off", (uint)offset);

        if (detailed)
        {
            var items = await ReadDetailedTransactions(cmd, ct);
            if (skipCount)
            {
                bool hasMore = items.Count > limit;
                if (hasMore) items.RemoveAt(items.Count - 1);
                var tp = hasMore ? page + 1 : page;
                return new PaginatedResponse<TransactionDetailDto>(items, page, limit, -1, tp);
            }
            var totalPagesD = (int)Math.Ceiling((double)totalCount / limit);
            return new PaginatedResponse<TransactionDetailDto>(items, page, limit, totalCount, totalPagesD);
        }
        else
        {
            var items = new List<TransactionDto>();
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                items.Add(ReadTransactionDto(reader));
            }
            if (skipCount)
            {
                bool hasMore = items.Count > limit;
                if (hasMore) items.RemoveAt(items.Count - 1);
                var tp = hasMore ? page + 1 : page;
                return new PaginatedResponse<TransactionDto>(items, page, limit, -1, tp);
            }
            var totalPages = (int)Math.Ceiling((double)totalCount / limit);
            return new PaginatedResponse<TransactionDto>(items, page, limit, totalCount, totalPages);
        }
    }

    private async Task<List<TransactionDetailDto>> ReadDetailedTransactions(
        System.Data.Common.DbCommand cmd, CancellationToken ct)
    {
        var txRows = new List<(string Hash, ulong Tick, uint Epoch, string From, string To,
            ulong Amount, ushort InputType, string? InputData, bool Executed, DateTime Timestamp,
            int LogIdFrom, ushort LogIdLength)>();

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            txRows.Add((
                reader.GetString(0),
                reader.GetFieldValue<ulong>(1),
                reader.GetFieldValue<uint>(2),
                reader.GetString(3),
                reader.GetString(4),
                reader.GetFieldValue<ulong>(5),
                reader.GetFieldValue<ushort>(6),
                reader.IsDBNull(7) ? null : reader.GetString(7),
                reader.GetFieldValue<byte>(8) == 1,
                reader.GetDateTime(9),
                reader.GetFieldValue<int>(10),
                reader.GetFieldValue<ushort>(11)
            ));
        }

        // Batch-fetch all logs for these transactions
        var logsByKey = new Dictionary<(ulong Tick, int LogIdFrom, int LogIdEnd), List<LogDto>>();
        var logRanges = txRows
            .Where(t => t.LogIdFrom >= 0 && t.LogIdLength > 0)
            .Select(t => (t.Tick, t.LogIdFrom, LogIdEnd: t.LogIdFrom + t.LogIdLength))
            .Distinct()
            .ToList();

        if (logRanges.Count > 0)
        {
            // Single batched query across all ticks in the result set. For bulk
            // queries (e.g. epoch-wide) this collapses what used to be O(distinct_ticks)
            // sequential round-trips into a single one. We chunk the tick list
            // to keep the IN(...) clause within ClickHouse's max query size.
            const int TickChunkSize = 1000;
            var allTicks = logRanges.Select(r => r.Tick).Distinct().ToList();
            var logsByTick = new Dictionary<ulong, List<(uint LogId, LogDto Log)>>();

            for (int i = 0; i < allTicks.Count; i += TickChunkSize)
            {
                var chunk = allTicks.Skip(i).Take(TickChunkSize).ToList();
                var tickList = string.Join(",", chunk);

                await using var logCmd = _connection.CreateCommand();
                logCmd.CommandText = $@"
                    SELECT tick_number, log_id, log_type, tx_hash, source_address,
                           dest_address, amount, asset_name, timestamp
                    FROM logs
                    WHERE tick_number IN ({tickList})
                    ORDER BY tick_number, log_id";

                await using var logReader = await logCmd.ExecuteReaderAsync(ct);
                while (await logReader.ReadAsync(ct))
                {
                    var tick = logReader.GetFieldValue<ulong>(0);
                    var logId = logReader.GetFieldValue<uint>(1);
                    var dto = ReadLogDto(logReader);
                    if (!logsByTick.TryGetValue(tick, out var list))
                    {
                        list = new List<(uint, LogDto)>();
                        logsByTick[tick] = list;
                    }
                    list.Add((logId, dto));
                }
            }

            // Distribute logs to their transactions (range filter happens in-memory).
            foreach (var range in logRanges)
            {
                var key = (range.Tick, range.LogIdFrom, range.LogIdEnd);
                if (logsByTick.TryGetValue(range.Tick, out var allLogs))
                {
                    logsByKey[key] = allLogs
                        .Where(l => l.LogId >= range.LogIdFrom && l.LogId < range.LogIdEnd)
                        .Select(l => l.Log)
                        .ToList();
                }
                else
                {
                    logsByKey[key] = new List<LogDto>();
                }
            }
        }

        var items = new List<TransactionDetailDto>();
        foreach (var tx in txRows)
        {
            var isCoreTransaction = string.Equals(tx.To, AddressLabelService.BurnAddress, StringComparison.OrdinalIgnoreCase);
            var inputTypeName = isCoreTransaction && CoreTransactionInputTypes.IsKnownType(tx.InputType)
                ? CoreTransactionInputTypes.GetDisplayName(tx.InputType) : null;
            // Mining-solution / doge-share / ant-colony txs go to a computor's
            // identity, NOT the burn address, so the burn gate alone would skip
            // them. Also try to decode when the destination isn't a smart
            // contract AND the input_type is a recognised core-protocol type.
            // (Contract-scoped procedure indices overlap numerically, so we
            // still gate on IsSmartContract to avoid mis-decoding a contract
            // call as a core tx.)
            var isNonContractDest = !isCoreTransaction && !_labelService.IsSmartContract(tx.To);
            var parsedInput = (isCoreTransaction || (isNonContractDest && TransactionInputParser.IsCoreProtocolType(tx.InputType)))
                ? TransactionInputParser.Parse(tx.InputType, tx.InputData)
                : null;

            var logs = new List<LogDto>();
            if (tx.LogIdFrom >= 0 && tx.LogIdLength > 0)
            {
                var key = (tx.Tick, tx.LogIdFrom, tx.LogIdFrom + (int)tx.LogIdLength);
                logsByKey.TryGetValue(key, out logs!);
                logs ??= new List<LogDto>();
            }

            items.Add(new TransactionDetailDto(
                tx.Hash, tx.Tick, tx.Epoch, tx.From, tx.To, tx.Amount,
                tx.InputType, inputTypeName, tx.InputData, parsedInput,
                tx.Executed, tx.Timestamp, logs));
        }

        return items;
    }

    public async Task<PaginatedResponse<TransferDto>> GetLogsByTickPagedAsync(
        ulong tickNumber, int page, int limit, string? fromAddress = null, string? toAddress = null,
        byte? logType = null, ulong? minAmount = null, CancellationToken ct = default)
    {
        var offset = (page - 1) * limit;
        var conditions = new List<string> { $"tick_number = {{tick:UInt64}}" };

        // Build filter conditions
        if (!string.IsNullOrEmpty(fromAddress))
            conditions.Add($"source_address = {{fromAddr:String}}");
        if (!string.IsNullOrEmpty(toAddress))
            conditions.Add($"dest_address = {{toAddr:String}}");
        if (logType.HasValue)
            conditions.Add($"log_type = {{logType:UInt8}}");
        if (minAmount.HasValue)
            conditions.Add($"amount >= {{minAmt:UInt64}}");

        var whereClause = string.Join(" AND ", conditions);

        // Get total count
        await using var countCmd = _connection.CreateCommand();
        countCmd.CommandText = $"SELECT count() FROM logs WHERE {whereClause}";
        AddParam(countCmd, "tick", tickNumber);
        if (!string.IsNullOrEmpty(fromAddress))
            AddParam(countCmd, "fromAddr", fromAddress);
        if (!string.IsNullOrEmpty(toAddress))
            AddParam(countCmd, "toAddr", toAddress);
        if (logType.HasValue)
            AddParam(countCmd, "logType", logType.Value);
        if (minAmount.HasValue)
            AddParam(countCmd, "minAmt", minAmount.Value);
        var totalCount = Convert.ToInt32(await countCmd.ExecuteScalarAsync(ct));

        // Get paginated items
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            SELECT tick_number, epoch, log_id, log_type, tx_hash, source_address,
                   dest_address, amount, asset_name, timestamp
            FROM logs
            WHERE {whereClause}
            ORDER BY log_id
            LIMIT {{lim:UInt32}} OFFSET {{off:UInt32}}";
        AddParam(cmd, "tick", tickNumber);
        if (!string.IsNullOrEmpty(fromAddress))
            AddParam(cmd, "fromAddr", fromAddress);
        if (!string.IsNullOrEmpty(toAddress))
            AddParam(cmd, "toAddr", toAddress);
        if (logType.HasValue)
            AddParam(cmd, "logType", logType.Value);
        if (minAmount.HasValue)
            AddParam(cmd, "minAmt", minAmount.Value);
        AddParam(cmd, "lim", (uint)limit);
        AddParam(cmd, "off", (uint)offset);

        var items = new List<TransferDto>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            items.Add(ReadTransferDto(reader));
        }

        var totalPages = (int)Math.Ceiling((double)totalCount / limit);
        return new PaginatedResponse<TransferDto>(items, page, limit, totalCount, totalPages);
    }

    public async Task<object> GetTransactionsAsync(
        int page, int limit, string? address = null, string? direction = null,
        ulong? minAmount = null, bool? executed = null, int? inputType = null,
        string? toAddress = null, bool coreOnly = false, bool detailed = false,
        uint? epoch = null, ulong? tickFrom = null, ulong? tickTo = null,
        string? sort = null,
        CancellationToken ct = default)
    {
        var offset = (page - 1) * limit;

        // Build PREWHERE for address (uses bloom filter index) and WHERE for other filters
        var prewhereClause = "";
        var conditions = new List<string>();

        // Use UNION approach for undirected address queries to allow bloom filter usage.
        // OR across two columns (from=X OR to=X) defeats bloom filters.
        var useUnionApproach = !string.IsNullOrEmpty(address) && string.IsNullOrEmpty(direction);

        if (!string.IsNullOrEmpty(address) && !useUnionApproach)
        {
            if (direction == "from")
                prewhereClause = $"PREWHERE from_address = {{addr:String}}";
            else if (direction == "to")
                prewhereClause = $"PREWHERE to_address = {{addr:String}}";
        }

        // Epoch first — partition prune via PARTITION BY epoch. Tick range next —
        // in-order scan via ORDER BY (tick_number, hash). Both put before
        // anything that uses an index so ClickHouse can short-circuit.
        if (epoch.HasValue)
            conditions.Add($"epoch = {{epoch:UInt32}}");
        if (tickFrom.HasValue)
            conditions.Add($"tick_number >= {{tickFrom:UInt64}}");
        if (tickTo.HasValue)
            conditions.Add($"tick_number <= {{tickTo:UInt64}}");

        if (minAmount.HasValue)
            conditions.Add($"amount >= {{minAmt:UInt64}}");

        if (executed.HasValue)
            conditions.Add($"executed = {{exec:UInt8}}");

        if (inputType.HasValue)
            conditions.Add($"input_type = {{inputType:UInt16}}");

        if (!string.IsNullOrEmpty(toAddress))
            conditions.Add($"to_address = {{toAddr:String}}");
        if (coreOnly)
            conditions.Add($"to_address = {{burnAddr:String}}");

        var whereClause = conditions.Count > 0
            ? "WHERE " + string.Join(" AND ", conditions)
            : "";

        // Skip the expensive count() when the result is already scoped — by
        // address (existing path) or by epoch / tick range (bulk-sync path).
        // For those we fetch limit+1 to detect hasMore. For unscoped global
        // queries the count is cheap (and clients want it for paging UI).
        var skipCount = !string.IsNullOrEmpty(address)
                        || epoch.HasValue
                        || tickFrom.HasValue
                        || tickTo.HasValue;
        var fetchLimit = skipCount ? limit + 1 : limit;

        Task<long>? countTask = null;
        var countCmd = skipCount ? null : _connection.CreateCommand();
        if (countCmd != null)
        {
            countCmd.CommandText = $"SELECT count() FROM transactions {prewhereClause} {whereClause}";
            if (epoch.HasValue)
                AddParam(countCmd, "epoch", epoch.Value);
            if (tickFrom.HasValue)
                AddParam(countCmd, "tickFrom", tickFrom.Value);
            if (tickTo.HasValue)
                AddParam(countCmd, "tickTo", tickTo.Value);
            if (minAmount.HasValue)
                AddParam(countCmd, "minAmt", minAmount.Value);
            if (executed.HasValue)
                AddParam(countCmd, "exec", (byte)(executed.Value ? 1 : 0));
            if (inputType.HasValue)
                AddParam(countCmd, "inputType", (ushort)inputType.Value);
            if (!string.IsNullOrEmpty(toAddress))
                AddParam(countCmd, "toAddr", toAddress);
            if (coreOnly)
                AddParam(countCmd, "burnAddr", AddressLabelService.BurnAddress);

            countTask = Task.Run(async () =>
                Convert.ToInt64(await countCmd.ExecuteScalarAsync(ct)), ct);
        }

        var columns = detailed
            ? "hash, tick_number, epoch, from_address, to_address, amount, input_type, input_data, executed, timestamp, log_id_from, log_id_length"
            : "hash, tick_number, epoch, from_address, to_address, amount, input_type, executed, timestamp";
        var groupByColumns = detailed
            ? "hash, tick_number, epoch, from_address, to_address, amount, input_type, input_data, executed, timestamp, log_id_from, log_id_length"
            : "hash, tick_number, epoch, from_address, to_address, amount, input_type, executed, timestamp";

        await using var cmd = _connection.CreateCommand();
        if (useUnionApproach)
        {
            // UNION + dedup for listing (address may appear as both from and to)
            cmd.CommandText = $@"
                SELECT {columns}
                FROM (
                    SELECT {columns}
                    FROM transactions PREWHERE from_address = {{addr:String}} {whereClause}
                    UNION ALL
                    SELECT {columns}
                    FROM transactions PREWHERE to_address = {{addr:String}} {whereClause}
                )
                GROUP BY {groupByColumns}
                ORDER BY tick_number {(string.Equals(sort, "asc", StringComparison.OrdinalIgnoreCase) ? "ASC" : "DESC")}, hash
                LIMIT {{lim:UInt32}} OFFSET {{off:UInt32}}";
        }
        else
        {
            cmd.CommandText = $@"
                SELECT {columns}
                FROM transactions
                {prewhereClause}
                {whereClause}
                ORDER BY tick_number {(string.Equals(sort, "asc", StringComparison.OrdinalIgnoreCase) ? "ASC" : "DESC")}, hash
                LIMIT {{lim:UInt32}} OFFSET {{off:UInt32}}";
        }
        if (!string.IsNullOrEmpty(address))
            AddParam(cmd, "addr", address);
        if (epoch.HasValue)
            AddParam(cmd, "epoch", epoch.Value);
        if (tickFrom.HasValue)
            AddParam(cmd, "tickFrom", tickFrom.Value);
        if (tickTo.HasValue)
            AddParam(cmd, "tickTo", tickTo.Value);
        if (minAmount.HasValue)
            AddParam(cmd, "minAmt", minAmount.Value);
        if (executed.HasValue)
            AddParam(cmd, "exec", (byte)(executed.Value ? 1 : 0));
        if (inputType.HasValue)
            AddParam(cmd, "inputType", (ushort)inputType.Value);
        if (!string.IsNullOrEmpty(toAddress))
            AddParam(cmd, "toAddr", toAddress);
        if (coreOnly)
            AddParam(cmd, "burnAddr", AddressLabelService.BurnAddress);
        AddParam(cmd, "lim", (uint)fetchLimit);
        AddParam(cmd, "off", (uint)offset);

        try
        {
            if (detailed)
            {
                var items = await ReadDetailedTransactions(cmd, ct);
                if (skipCount)
                {
                    var hasMore = items.Count > limit;
                    if (hasMore) items.RemoveAt(items.Count - 1);
                    var totalPages = hasMore ? page + 1 : page;
                    return new PaginatedResponse<TransactionDetailDto>(items, page, limit, -1, totalPages);
                }
                else
                {
                    var totalCount = await countTask!;
                    return new PaginatedResponse<TransactionDetailDto>(
                        items, page, limit, totalCount, (int)Math.Ceiling((double)totalCount / limit));
                }
            }
            else
            {
                var items = new List<TransactionDto>();
                await using var reader = await cmd.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    items.Add(ReadTransactionDto(reader));
                }

                if (skipCount)
                {
                    var hasMore = items.Count > limit;
                    if (hasMore) items.RemoveAt(items.Count - 1);
                    var totalPages = hasMore ? page + 1 : page;
                    return new PaginatedResponse<TransactionDto>(items, page, limit, -1, totalPages);
                }
                else
                {
                    var totalCount = await countTask!;
                    return new PaginatedResponse<TransactionDto>(
                        items, page, limit, totalCount, (int)Math.Ceiling((double)totalCount / limit));
                }
            }
        }
        finally
        {
            if (countCmd != null) await countCmd.DisposeAsync();
        }
    }

    public async Task<TransactionDetailDto?> GetTransactionByHashAsync(string hash, CancellationToken ct = default)
    {
        // Check if this is a special transaction (smart contract lifecycle event)
        if (SpecialTransactionTypes.IsSpecialTransaction(hash))
        {
            // Special transactions are handled separately
            return null;
        }

        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            SELECT hash, tick_number, epoch, from_address, to_address, amount,
                   input_type, input_data, executed, timestamp, log_id_from, log_id_length
            FROM transactions
            WHERE hash = {{hash:String}}";
        AddParam(cmd, "hash", hash);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
            return null;

        var txHash = reader.GetString(0);
        var tickNumber = reader.GetFieldValue<ulong>(1);
        var epoch = reader.GetFieldValue<uint>(2);
        var fromAddr = reader.GetString(3);
        var toAddr = reader.GetString(4);
        var amount = reader.GetFieldValue<ulong>(5);
        var inputType = reader.GetFieldValue<ushort>(6);
        var inputData = reader.IsDBNull(7) ? null : reader.GetString(7);
        var executed = reader.GetFieldValue<byte>(8) == 1;
        var timestamp = reader.GetDateTime(9);
        var logIdFrom = reader.GetFieldValue<int>(10);
        var logIdLength = reader.GetFieldValue<ushort>(11);

        // Get associated logs
        var logs = new List<LogDto>();
        if (logIdFrom >= 0 && logIdLength > 0)
        {
            await using var logCmd = _connection.CreateCommand();
            logCmd.CommandText = $@"
                SELECT tick_number, log_id, log_type, tx_hash, source_address,
                       dest_address, amount, asset_name, timestamp
                FROM logs
                WHERE tick_number = {{tick:UInt64}}
                  AND log_id >= {{logIdFrom:Int32}}
                  AND log_id < {{logIdEnd:Int32}}
                ORDER BY log_id";
            AddParam(logCmd, "tick", tickNumber);
            AddParam(logCmd, "logIdFrom", logIdFrom);
            AddParam(logCmd, "logIdEnd", logIdFrom + logIdLength);

            await using var logReader = await logCmd.ExecuteReaderAsync(ct);
            while (await logReader.ReadAsync(ct))
            {
                logs.Add(ReadLogDto(logReader));
            }
        }

        var isCoreTransaction = string.Equals(toAddr, AddressLabelService.BurnAddress, StringComparison.OrdinalIgnoreCase);
        var inputTypeName = isCoreTransaction && CoreTransactionInputTypes.IsKnownType(inputType)
            ? CoreTransactionInputTypes.GetDisplayName(inputType) : null;
        // See list-endpoint gate for rationale — mining/doge/ant-colony txs go
        // to a computor's identity, not the burn address, so we also decode
        // recognised core input types when the destination isn't a smart contract.
        var isNonContractDest = !isCoreTransaction && !_labelService.IsSmartContract(toAddr);
        var parsedInput = (isCoreTransaction || (isNonContractDest && TransactionInputParser.IsCoreProtocolType(inputType)))
            ? TransactionInputParser.Parse(inputType, inputData)
            : null;

        return new TransactionDetailDto(
            txHash, tickNumber, epoch, fromAddr, toAddr, amount,
            inputType, inputTypeName, inputData, parsedInput, executed, timestamp, logs);
    }

    public async Task<SpecialTransactionDto?> GetSpecialTransactionAsync(string txHash, CancellationToken ct = default)
    {
        var parsed = SpecialTransactionTypes.ParseSpecialTransaction(txHash);
        if (parsed == null)
            return null;

        var (type, tickNumber) = parsed.Value;

        // Query logs that have this special tx hash
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            SELECT tick_number, log_id, log_type, tx_hash, source_address,
                   dest_address, amount, asset_name, timestamp
            FROM logs
            WHERE tx_hash = {{txHash:String}}
            ORDER BY log_id";
        AddParam(cmd, "txHash", txHash);

        var logs = new List<LogDto>();
        DateTime? timestamp = null;

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            timestamp ??= reader.GetDateTime(8);
            logs.Add(ReadLogDto(reader));
        }

        // If no logs found, try to get tick timestamp for display
        if (!timestamp.HasValue)
        {
            await using var tickCmd = _connection.CreateCommand();
            tickCmd.CommandText = "SELECT timestamp FROM ticks WHERE tick_number = {tick:UInt64} LIMIT 1";
            AddParam(tickCmd, "tick", tickNumber);
            var tickResult = await tickCmd.ExecuteScalarAsync(ct);
            timestamp = tickResult is DateTime ts ? ts : DateTime.UtcNow;
        }

        return new SpecialTransactionDto(
            txHash,
            type,
            SpecialTransactionTypes.GetTypeName(type),
            tickNumber,
            timestamp ?? DateTime.UtcNow,
            logs
        );
    }

    public async Task<PaginatedResponse<TransferDto>> GetTransfersAsync(
        int page, int limit, string? address = null, byte? logType = null,
        ulong? minAmount = null, List<byte>? logTypes = null,
        uint? epoch = null, string? fromAddress = null, string? toAddress = null,
        CancellationToken ct = default)
    {
        var offset = (page - 1) * limit;

        // Build PREWHERE for address (uses bloom/minmax index) and WHERE for other filters
        var prewhereConditions = new List<string>();
        var conditions = new List<string>();

        // Epoch filter (enables partition pruning)
        if (epoch.HasValue)
            conditions.Add($"epoch = {{epoch:UInt32}}");

        // Specific from/to address filters
        if (!string.IsNullOrEmpty(fromAddress))
            prewhereConditions.Add($"source_address = {{fromAddr:String}}");
        if (!string.IsNullOrEmpty(toAddress))
            prewhereConditions.Add($"dest_address = {{toAddr:String}}");

        // Generic address filter: use UNION approach so each branch can use bloom filter
        var useUnionForLogs = prewhereConditions.Count == 0 && !string.IsNullOrEmpty(address);

        if (!useUnionForLogs && prewhereConditions.Count == 0 && !string.IsNullOrEmpty(address))
        {
            prewhereConditions.Add($"(source_address = {{addr:String}} OR dest_address = {{addr:String}})");
        }

        var prewhereClause = prewhereConditions.Count > 0
            ? "PREWHERE " + string.Join(" AND ", prewhereConditions)
            : "";

        // Single log type filter (for backwards compatibility)
        if (logType.HasValue)
            conditions.Add($"log_type = {{logType:UInt8}}");

        // Multiple log types filter (e.g., logTypes=0,1,2)
        if (logTypes != null && logTypes.Count > 0)
            conditions.Add($"log_type IN ({string.Join(",", logTypes)})");

        if (minAmount.HasValue)
            conditions.Add($"amount >= {{minAmt:UInt64}}");

        var whereClause = conditions.Count > 0
            ? "WHERE " + string.Join(" AND ", conditions)
            : "";

        // For address-scoped queries, skip the expensive count() — fetch limit+1 to detect hasMore.
        // For global/specific-filter queries, count is acceptable.
        var skipCount = useUnionForLogs;
        var fetchLimit = skipCount ? limit + 1 : limit;

        Task<long>? countTask = null;
        var countCmd = skipCount ? null : _connection.CreateCommand();
        if (countCmd != null)
        {
            countCmd.CommandText = $"SELECT count() FROM logs {prewhereClause} {whereClause}";
            if (!string.IsNullOrEmpty(fromAddress))
                AddParam(countCmd, "fromAddr", fromAddress);
            if (!string.IsNullOrEmpty(toAddress))
                AddParam(countCmd, "toAddr", toAddress);
            if (prewhereConditions.Count > 0 && string.IsNullOrEmpty(fromAddress) && string.IsNullOrEmpty(toAddress) && !string.IsNullOrEmpty(address))
                AddParam(countCmd, "addr", address!);
            if (epoch.HasValue)
                AddParam(countCmd, "epoch", epoch.Value);
            if (logType.HasValue)
                AddParam(countCmd, "logType", logType.Value);
            if (minAmount.HasValue)
                AddParam(countCmd, "minAmt", minAmount.Value);

            countTask = Task.Run(async () =>
                Convert.ToInt64(await countCmd.ExecuteScalarAsync(ct)), ct);
        }

        await using var cmd = _connection.CreateCommand();
        if (useUnionForLogs)
        {
            // Order + limit INSIDE each branch: because the inner ORDER BY matches
            // the table's sort key (tick_number, log_id), ClickHouse reads newest
            // granules first and stops as soon as it has `scan` rows — no full-table
            // scan, and a bounded top-N heap instead of buffering every matching row.
            // Each branch yields at most `scan` = offset+limit+1 rows, so the merged
            // set the outer query sees is tiny.
            //
            // Dedup (self-transfers appear in both branches; ReplacingMergeTree leaves
            // unmerged duplicates) is done with LIMIT 1 BY (tick_number, log_id) — that
            // pair uniquely identifies a log row after RMT collapse — which is a cheap
            // bounded op, NOT the all-column GROUP BY hash table that was OOM-killing
            // the server on hot wallets.
            cmd.CommandText = $@"
                SELECT tick_number, epoch, log_id, log_type, tx_hash, source_address,
                       dest_address, amount, asset_name, timestamp
                FROM (
                    SELECT tick_number, epoch, log_id, log_type, tx_hash, source_address,
                           dest_address, amount, asset_name, timestamp
                    FROM logs PREWHERE source_address = {{addr:String}} {whereClause}
                    ORDER BY tick_number DESC, log_id DESC
                    LIMIT {{scan:UInt32}}
                    UNION ALL
                    SELECT tick_number, epoch, log_id, log_type, tx_hash, source_address,
                           dest_address, amount, asset_name, timestamp
                    FROM logs PREWHERE dest_address = {{addr:String}} {whereClause}
                    ORDER BY tick_number DESC, log_id DESC
                    LIMIT {{scan:UInt32}}
                )
                ORDER BY tick_number DESC, log_id DESC
                LIMIT 1 BY tick_number, log_id
                LIMIT {{lim:UInt32}} OFFSET {{off:UInt32}}";
        }
        else
        {
            cmd.CommandText = $@"
                SELECT tick_number, epoch, log_id, log_type, tx_hash, source_address,
                       dest_address, amount, asset_name, timestamp
                FROM logs
                {prewhereClause}
                {whereClause}
                ORDER BY tick_number DESC, log_id DESC
                LIMIT {{lim:UInt32}} OFFSET {{off:UInt32}}";
        }
        if (!string.IsNullOrEmpty(fromAddress))
            AddParam(cmd, "fromAddr", fromAddress);
        if (!string.IsNullOrEmpty(toAddress))
            AddParam(cmd, "toAddr", toAddress);
        if (useUnionForLogs || (prewhereConditions.Count > 0 && string.IsNullOrEmpty(fromAddress) && string.IsNullOrEmpty(toAddress) && !string.IsNullOrEmpty(address)))
            AddParam(cmd, "addr", address!);
        if (epoch.HasValue)
            AddParam(cmd, "epoch", epoch.Value);
        if (logType.HasValue)
            AddParam(cmd, "logType", logType.Value);
        if (minAmount.HasValue)
            AddParam(cmd, "minAmt", minAmount.Value);
        AddParam(cmd, "lim", (uint)fetchLimit);
        AddParam(cmd, "off", (uint)offset);
        // Depth each UNION branch must reach so the outer OFFSET+LIMIT can be satisfied
        // after dedup. Bounded by the API's max-offset guard, so this stays small.
        if (useUnionForLogs)
            AddParam(cmd, "scan", (uint)(offset + fetchLimit));

        var items = new List<TransferDto>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            items.Add(ReadTransferDto(reader));
        }

        try
        {
            if (skipCount)
            {
                var hasMore = items.Count > limit;
                if (hasMore) items.RemoveAt(items.Count - 1);
                var totalPages = hasMore ? page + 1 : page;
                return new PaginatedResponse<TransferDto>(items, page, limit, -1, totalPages);
            }
            else
            {
                var totalCount = await countTask!;
                return new PaginatedResponse<TransferDto>(
                    items, page, limit, totalCount, (int)Math.Ceiling((double)totalCount / limit));
            }
        }
        finally
        {
            if (countCmd != null) await countCmd.DisposeAsync();
        }
    }

    public async Task<AddressDto> GetAddressSummaryAsync(string address, CancellationToken ct = default)
    {
        // Split OR into UNION so each branch can use its own bloom_filter index.
        // OR across two columns (from_address=X OR to_address=X) defeats bloom filters
        // and causes full table scans (~120M rows).
        await using var txCmd = _connection.CreateCommand();
        txCmd.CommandText = $@"
            SELECT toUInt32(sum(cnt)) FROM (
                SELECT count() as cnt FROM transactions PREWHERE from_address = {{addr:String}}
                UNION ALL
                SELECT count() as cnt FROM transactions PREWHERE to_address = {{addr:String}}
            )";
        AddParam(txCmd, "addr", address);
        var txCount = Convert.ToUInt32(await txCmd.ExecuteScalarAsync(ct));

        await using var logCmd = _connection.CreateCommand();
        logCmd.CommandText = $@"
            SELECT
                COALESCE(sum(incoming), 0) as incoming,
                COALESCE(sum(outgoing), 0) as outgoing,
                toUInt32(sum(cnt)) as transfer_count
            FROM (
                SELECT
                    sumIf(amount, log_type = 0) as incoming,
                    0 as outgoing,
                    count() as cnt
                FROM logs PREWHERE dest_address = {{addr:String}}
                UNION ALL
                SELECT
                    0 as incoming,
                    sumIf(amount, log_type = 0) as outgoing,
                    count() as cnt
                FROM logs PREWHERE source_address = {{addr:String}}
            )";
        AddParam(logCmd, "addr", address);

        ulong incomingAmount = 0, outgoingAmount = 0;
        uint transferCount = 0;
        await using var reader = await logCmd.ExecuteReaderAsync(ct);
        if (await reader.ReadAsync(ct))
        {
            incomingAmount = Convert.ToUInt64(reader.GetValue(0));
            outgoingAmount = Convert.ToUInt64(reader.GetValue(1));
            transferCount = Convert.ToUInt32(reader.GetValue(2));
        }

        return new AddressDto(
            address,
            incomingAmount > outgoingAmount ? incomingAmount - outgoingAmount : 0,
            incomingAmount,
            outgoingAmount,
            txCount,
            transferCount
        );
    }

    public async Task<NetworkStatsDto> GetNetworkStatsAsync(CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        // Use materialized views instead of full table scans on transactions/logs
        cmd.CommandText = @"
            SELECT
                (SELECT max(tick_number) FROM ticks) as latest_tick,
                (SELECT max(epoch) FROM ticks) as current_epoch,
                (SELECT sum(tx_count) FROM daily_tx_volume) as total_txs,
                (SELECT sum(log_count) FROM daily_log_stats) as total_logs,
                (SELECT sum(total_volume) FROM daily_tx_volume) as total_volume";

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (await reader.ReadAsync(ct))
        {
            return new NetworkStatsDto(
                reader.IsDBNull(0) ? 0 : reader.GetFieldValue<ulong>(0),
                reader.IsDBNull(1) ? 0 : reader.GetFieldValue<uint>(1),
                reader.IsDBNull(2) ? 0 : reader.GetFieldValue<ulong>(2),
                reader.IsDBNull(3) ? 0 : reader.GetFieldValue<ulong>(3),
                reader.IsDBNull(4) ? 0 : reader.GetFieldValue<ulong>(4),
                DateTime.UtcNow
            );
        }

        return new NetworkStatsDto(0, 0, 0, 0, 0, DateTime.UtcNow);
    }

    public async Task<List<ChartDataPointDto>> GetTxVolumeChartAsync(
        string period, CancellationToken ct = default)
    {
        var days = period switch
        {
            "week" => 7,
            "month" => 30,
            _ => 1
        };

        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            SELECT date, tx_count, total_volume
            FROM daily_tx_volume
            WHERE date >= today() - {{days:UInt32}}
            ORDER BY date";
        AddParam(cmd, "days", (uint)days);

        var items = new List<ChartDataPointDto>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            items.Add(new ChartDataPointDto(
                reader.GetDateTime(0),
                reader.GetFieldValue<ulong>(1),
                reader.GetFieldValue<ulong>(2)
            ));
        }

        return items;
    }

    public async Task<SearchResponse> SearchAsync(string query, CancellationToken ct = default)
    {
        var results = new List<SearchResultDto>();

        // Check if it's a special transaction (smart contract lifecycle event)
        if (SpecialTransactionTypes.IsSpecialTransaction(query))
        {
            var parsed = SpecialTransactionTypes.ParseSpecialTransaction(query);
            if (parsed != null)
            {
                results.Add(new SearchResultDto(
                    SearchResultType.Transaction,
                    query,
                    SpecialTransactionTypes.GetTypeName(parsed.Value.Type)));
            }
            return new SearchResponse(query, results);
        }

        // Pre-check input format to only run the relevant query
        var isNumber = ulong.TryParse(query, out var tickNumber);
        var is60CharLower = query.Length == 60 && query.All(c => (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9'));
        var is60CharUpper = query.Length == 60 && query.All(c => c >= 'A' && c <= 'Z');

        if (isNumber)
        {
            // Tick lookup
            await using var tickCmd = _connection.CreateCommand();
            tickCmd.CommandText = "SELECT tick_number FROM ticks WHERE tick_number = {tick:UInt64} LIMIT 1";
            AddParam(tickCmd, "tick", tickNumber);
            var tickResult = await tickCmd.ExecuteScalarAsync(ct);
            if (tickResult != null)
                results.Add(new SearchResultDto(SearchResultType.Tick, tickNumber.ToString(), $"Tick {tickNumber}"));
        }
        else if (is60CharLower)
        {
            // Transaction hash lookup (uses bloom filter index on hash)
            await using var txCmd = _connection.CreateCommand();
            txCmd.CommandText = $"SELECT hash FROM transactions PREWHERE hash = {{q:String}} LIMIT 1";
            AddParam(txCmd, "q", query);
            var txResult = await txCmd.ExecuteScalarAsync(ct);
            if (txResult != null)
                results.Add(new SearchResultDto(SearchResultType.Transaction, query, "Transaction"));
        }
        else if (is60CharUpper)
        {
            // Address — valid format, return directly (address page handles display)
            results.Add(new SearchResultDto(SearchResultType.Address, query, "Address"));
        }
        else
        {
            // Label/name search (in-memory, no DB query)
            await _labelService.EnsureFreshDataAsync();
            var labelMatches = _labelService.SearchByLabel(query, 10);

            foreach (var match in labelMatches)
            {
                var displayName = match.Type switch
                {
                    "smartcontract" => $"[{match.Label}]",
                    "exchange" => $"#{match.Label}",
                    "tokenissuer" => $"${match.Label}",
                    _ => match.Label
                };
                results.Add(new SearchResultDto(SearchResultType.Address, match.Address, displayName));
            }
        }

        return new SearchResponse(query, results);
    }

    // =====================================================
    // EPOCH STATISTICS
    // =====================================================

    public async Task<List<EpochSummaryDto>> GetEpochsAsync(int limit = 50, CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        // Use epoch_meta for authoritative tick boundaries (initial_tick, end_tick)
        // For incomplete epochs (is_complete=0 or end_tick=0), fall back to last tick from ticks table
        // For completed epochs with stored stats, use them directly.
        // For the current (incomplete) epoch, fall back to materialized views.
        cmd.CommandText = $@"
            SELECT
                em.epoch,
                if(em.is_complete = 1 AND em.tick_count > 0, em.tick_count, COALESCE(ts.tick_count, 0)) as tick_count,
                if(em.is_complete = 1 AND em.empty_tick_count > 0, em.empty_tick_count, COALESCE(ts.empty_tick_count, 0)) as empty_tick_count,
                if(em.is_complete = 1 AND em.tx_count > 0, em.tx_count, COALESCE(tx.tx_count, 0)) as tx_count,
                if(em.is_complete = 1 AND em.total_volume > 0, em.total_volume, COALESCE(tx.total_volume, 0)) as total_volume,
                if(em.is_complete = 1 AND em.active_addresses > 0, em.active_addresses,
                   COALESCE(tx.unique_senders, 0) + COALESCE(tx.unique_receivers, 0)) as active_addresses,
                COALESCE(ts.start_time, em.updated_at) as start_time,
                COALESCE(ts.end_time, em.updated_at) as end_time,
                em.initial_tick as first_tick,
                if(em.is_complete = 1 AND em.end_tick > 0, em.end_tick, COALESCE(ts.last_tick, em.initial_tick)) as last_tick
            FROM epoch_meta AS em FINAL
            LEFT JOIN (
                -- Count tick_number directly from `ticks` (deduped via uniqExact).
                -- The epoch_tick_stats MV is append-only and over-counts when the
                -- indexer re-inserts a tick (catch-up / retry / replay); its
                -- stored state isn't corrected when ReplacingMergeTree later
                -- collapses the rows. Scoped to the current epoch only — we
                -- still use em.tick_count for completed epochs (populated by
                -- ComputeAndStoreEpochStatsAsync, which also uses uniqExact).
                SELECT
                    epoch,
                    uniqExact(tick_number) AS tick_count,
                    uniqExactIf(tick_number, is_empty = 1) AS empty_tick_count,
                    minIf(timestamp, timestamp > toDateTime('2020-01-01')) AS start_time,
                    maxIf(timestamp, timestamp > toDateTime('2020-01-01')) AS end_time,
                    max(tick_number) AS last_tick
                FROM ticks
                WHERE epoch >= (SELECT max(epoch) FROM ticks)
                GROUP BY epoch
            ) ts ON em.epoch = ts.epoch
            LEFT JOIN (
                SELECT
                    epoch,
                    sum(tx_count) as tx_count,
                    sum(total_volume) as total_volume,
                    uniqMerge(unique_senders_state) as unique_senders,
                    uniqMerge(unique_receivers_state) as unique_receivers
                FROM epoch_tx_stats FINAL
                GROUP BY epoch
            ) tx ON em.epoch = tx.epoch
            ORDER BY em.epoch DESC
            LIMIT {{lim:UInt32}}";
        AddParam(cmd, "lim", (uint)limit);

        var items = new List<EpochSummaryDto>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            items.Add(new EpochSummaryDto(
                reader.GetFieldValue<uint>(0),  // epoch
                ToUInt64(reader.GetValue(1)),   // tick_count
                ToUInt64(reader.GetValue(2)),   // empty_tick_count
                ToUInt64(reader.GetValue(3)),   // tx_count
                ToDecimal(reader.GetValue(4)),  // total_volume
                ToUInt64(reader.GetValue(5)),   // active_addresses
                reader.GetDateTime(6),          // start_time
                reader.GetDateTime(7),          // end_time
                ToUInt64(reader.GetValue(8)),   // initial_tick
                ToUInt64(reader.GetValue(9))    // end_tick
            ));
        }

        return items;
    }

    public async Task<EpochStatsDto?> GetEpochStatsAsync(uint epoch, CancellationToken ct = default)
    {
        // Fast path: completed epochs with stored stats — single primary-key lookup,
        // no MV joins. The persisted snapshot is filled by ComputeAndStoreEpochStatsAsync
        // on epoch transition (and is backfillable via the admin endpoint).
        var meta = await GetEpochMetaAsync(epoch, ct);
        if (meta == null)
            return null;

        if (meta.IsComplete && meta.TickCount > 0 && meta.StartTime.HasValue && meta.EndTime.HasValue)
        {
            return new EpochStatsDto(
                meta.Epoch,
                meta.TickCount,
                meta.EmptyTickCount,
                meta.InitialTick,
                meta.EndTick > 0 ? meta.EndTick : meta.InitialTick,
                meta.StartTime.Value,
                meta.EndTime.Value,
                meta.TxCount,
                meta.TotalVolume,
                0, // unique_senders — not stored separately, only the aggregate active_addresses is
                0, // unique_receivers
                meta.ActiveAddresses,
                meta.TransferCount,
                meta.QuTransferred,
                meta.AssetTransferCount,
                meta.SolutionCount
            );
        }

        // Slow path: current/incomplete epoch — derive from materialized views.
        // Filter bad pre-2020 timestamps so the page never shows the "1999-11-30" sentinel.
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            SELECT
                em.epoch,
                COALESCE(ts.tick_count, 0) as tick_count,
                COALESCE(ts.empty_tick_count, 0) as empty_tick_count,
                em.initial_tick as first_tick,
                COALESCE(ts.last_tick, em.initial_tick) as last_tick,
                COALESCE(tt.start_time, em.updated_at) as start_time,
                COALESCE(tt.end_time, em.updated_at) as end_time,
                COALESCE(tx.tx_count, 0) as tx_count,
                COALESCE(tx.total_volume, 0) as total_volume,
                COALESCE(tx.unique_senders, 0) as unique_senders,
                COALESCE(tx.unique_receivers, 0) as unique_receivers,
                COALESCE(tx.unique_senders, 0) + COALESCE(tx.unique_receivers, 0) as active_addresses,
                COALESCE(tr.transfer_count, 0) as transfer_count,
                COALESCE(tr.qu_transferred, 0) as qu_transferred,
                COALESCE(asset.asset_transfer_count, 0) as asset_transfer_count,
                COALESCE(sol.solution_count, 0) as solution_count
            FROM epoch_meta AS em FINAL
            LEFT JOIN (
                -- Count from ticks directly (uniqExact dedups on tick_number).
                -- Filter by the epoch's actual tick range — the indexer can
                -- mis-label ticks (we've seen tick_number=0 and tick_numbers
                -- from other epochs sitting in this partition), which would
                -- otherwise inflate the count above the protocol max.
                SELECT
                    epoch,
                    uniqExact(tick_number) as tick_count,
                    uniqExactIf(tick_number, is_empty = 1) as empty_tick_count,
                    max(tick_number) as last_tick
                FROM ticks
                WHERE epoch = {{epoch:UInt32}}
                  AND tick_number BETWEEN {{minTick:UInt64}} AND {{maxTick:UInt64}}
                GROUP BY epoch
            ) ts ON em.epoch = ts.epoch
            LEFT JOIN (
                SELECT
                    epoch,
                    minIf(timestamp, timestamp > toDateTime('2020-01-01')) AS start_time,
                    maxIf(timestamp, timestamp > toDateTime('2020-01-01')) AS end_time
                FROM ticks
                WHERE epoch = {{epoch:UInt32}}
                GROUP BY epoch
            ) tt ON em.epoch = tt.epoch
            LEFT JOIN (
                SELECT
                    epoch,
                    sum(tx_count) as tx_count,
                    sum(total_volume) as total_volume,
                    uniqMerge(unique_senders_state) as unique_senders,
                    uniqMerge(unique_receivers_state) as unique_receivers
                FROM epoch_tx_stats FINAL
                WHERE epoch = {{epoch:UInt32}}
                GROUP BY epoch
            ) tx ON em.epoch = tx.epoch
            LEFT JOIN (
                SELECT
                    epoch,
                    sum(transfer_count) as transfer_count,
                    sum(qu_transferred) as qu_transferred
                FROM epoch_transfer_stats FINAL
                WHERE epoch = {{epoch:UInt32}}
                GROUP BY epoch
            ) tr ON em.epoch = tr.epoch
            LEFT JOIN (
                SELECT
                    epoch,
                    sum(count) as asset_transfer_count
                FROM epoch_transfer_by_type FINAL
                WHERE epoch = {{epoch:UInt32}} AND log_type != 0
                GROUP BY epoch
            ) asset ON em.epoch = asset.epoch
            LEFT JOIN (
                -- Same solution-count subquery as ComputeAndStoreEpochStatsAsync
                -- (input_type=2 to burn) — used for the live/incomplete-epoch path.
                SELECT epoch, count() AS solution_count
                FROM transactions
                WHERE epoch = {{epoch:UInt32}}
                  AND input_type = 2
                  AND to_address = {{burn:String}}
                GROUP BY epoch
            ) sol ON em.epoch = sol.epoch
            WHERE em.epoch = {{epoch:UInt32}}";
        AddParam(cmd, "epoch", epoch);
        // Range to filter out mis-labeled tick rows. For an incomplete epoch
        // (end_tick=0) use UInt64.MaxValue as upper bound — we still want all
        // properly-labeled ticks counted, just not random ones from other epochs.
        AddParam(cmd, "minTick", meta.InitialTick);
        AddParam(cmd, "maxTick", meta.EndTick > 0 ? meta.EndTick : ulong.MaxValue);
        AddParam(cmd, "burn", AddressLabelService.BurnAddress);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
            return null;

        return new EpochStatsDto(
            reader.GetFieldValue<uint>(0),
            ToUInt64(reader.GetValue(1)),
            ToUInt64(reader.GetValue(2)),
            ToUInt64(reader.GetValue(3)),
            ToUInt64(reader.GetValue(4)),
            reader.GetDateTime(5),
            reader.GetDateTime(6),
            ToUInt64(reader.GetValue(7)),
            ToDecimal(reader.GetValue(8)),
            ToUInt64(reader.GetValue(9)),
            ToUInt64(reader.GetValue(10)),
            ToUInt64(reader.GetValue(11)),
            ToUInt64(reader.GetValue(12)),
            ToDecimal(reader.GetValue(13)),
            ToUInt64(reader.GetValue(14)),
            ToUInt64(reader.GetValue(15))
        );
    }

    public async Task<List<EpochTransferByTypeDto>> GetEpochTransfersByTypeAsync(uint epoch, CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            SELECT
                epoch,
                log_type,
                sum(count) as count,
                sum(total_amount) as total_amount
            FROM epoch_transfer_by_type FINAL
            WHERE epoch = {{epoch:UInt32}}
            GROUP BY epoch, log_type
            ORDER BY count DESC";
        AddParam(cmd, "epoch", epoch);

        var items = new List<EpochTransferByTypeDto>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var logType = reader.GetFieldValue<byte>(1);
            items.Add(new EpochTransferByTypeDto(
                reader.GetFieldValue<uint>(0),
                logType,
                LogTypes.GetName(logType),
                ToUInt64(reader.GetValue(2)),
                ToDecimal(reader.GetValue(3))
            ));
        }

        return items;
    }

    // =====================================================
    // SC REWARD DISTRIBUTIONS
    // =====================================================

    private async Task<List<RewardDistributionDto>> GetPersistedRewardDistributionsAsync(
        uint epoch, string? contractAddress, CancellationToken ct)
    {
        var conditions = new List<string> { "epoch = {epoch:UInt32}" };
        if (!string.IsNullOrEmpty(contractAddress))
            conditions.Add("contract_address = {contractAddr:String}");

        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            SELECT epoch, contract_address, tick_number, total_amount, transfer_count, timestamp
            FROM reward_distributions FINAL
            WHERE {string.Join(" AND ", conditions)}
            ORDER BY tick_number DESC";
        AddParam(cmd, "epoch", epoch);
        if (!string.IsNullOrEmpty(contractAddress))
            AddParam(cmd, "contractAddr", contractAddress);

        var items = new List<RewardDistributionDto>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var totalAmount = reader.GetFieldValue<ulong>(3);
            var amountPerShare = (decimal)totalAmount / LogTypes.NumberOfComputors;
            items.Add(new RewardDistributionDto(
                reader.GetFieldValue<uint>(0),
                reader.GetString(1),
                null,
                reader.GetFieldValue<ulong>(2),
                totalAmount,
                amountPerShare,
                reader.GetFieldValue<uint>(4),
                reader.GetDateTime(5)
            ));
        }
        return items;
    }

    public async Task<EpochRewardSummaryDto> GetEpochRewardsAsync(uint epoch, CancellationToken ct = default)
    {
        var distributions = await GetRewardDistributionsAsync(epoch, null, ct);

        var totalDistributed = distributions.Aggregate(0UL, (sum, d) => sum + d.TotalAmount);

        return new EpochRewardSummaryDto(
            epoch,
            distributions,
            totalDistributed
        );
    }

    public async Task<ContractRewardHistoryDto> GetContractRewardsAsync(
        string address, int page = 1, int limit = 20, CancellationToken ct = default)
    {
        var offset = (page - 1) * limit;
        var (distributions, totalCount, totalAllTimeDistributed) = await GetRewardDistributionsPaginatedAsync(address, limit, offset, ct);

        var totalPages = (int)Math.Ceiling((double)totalCount / limit);

        return new ContractRewardHistoryDto(
            address,
            null, // Contract name will be resolved by frontend via label service
            distributions,
            totalAllTimeDistributed,
            page,
            limit,
            totalCount,
            totalPages,
            page < totalPages,
            page > 1
        );
    }

    private async Task<List<RewardDistributionDto>> GetRewardDistributionsAsync(
        uint? epoch, string? contractAddress, CancellationToken ct)
    {
        // For completed epochs, read pre-computed results (instant lookup).
        // Only fall back to the heavy live query when scanning the current epoch
        // (which is still in progress and not yet persisted).
        if (epoch.HasValue)
        {
            var currentEpoch = await GetCurrentEpochAsync(ct);
            if (currentEpoch.HasValue && epoch.Value < currentEpoch.Value)
            {
                var persisted = await GetPersistedRewardDistributionsAsync(epoch.Value, contractAddress, ct);
                // If persistence hasn't caught up yet (analytics service running behind),
                // fall through to the live query so we don't return an empty list.
                if (persisted.Count > 0) return persisted;
            }
        }

        // Build WHERE clause for filtering START markers (log_type = 255 is in PREWHERE)
        var startConditions = new List<string>();
        if (epoch.HasValue)
            startConditions.Add($"epoch = {{epoch:UInt32}}");

        var startWhereClause = startConditions.Count > 0
            ? string.Join(" AND ", startConditions) + " AND"
            : "";

        // Build WHERE clause for filtering by contract address (applied to transfers)
        var contractFilter = contractAddress != null
            ? $"AND t.source_address = {{contractAddr:String}}"
            : "";

        // Query to find reward START markers and calculate totals
        // The START marker (6217575821008262227) indicates beginning of distribution
        // The END marker (6217575821008457285) indicates end of distribution
        // All QU_TRANSFER logs between START and END are reward payments
        // The contract address is the source_address of the QU_TRANSFER logs (not from CustomMessage)
        //
        // Strategy: Use CROSS JOIN with WHERE to pair START/END markers (ClickHouse doesn't support inequality in JOIN ON),
        // then find the minimum END for each START, and extract contract address from the first transfer
        await using var cmd = _connection.CreateCommand();
        if (contractAddress != null)
            AddParam(cmd, "contractAddr", contractAddress);
        if (epoch.HasValue)
            AddParam(cmd, "epoch", epoch.Value);
        cmd.CommandText = $@"
            WITH start_markers AS (
                SELECT
                    epoch,
                    tick_number,
                    log_id as start_log_id,
                    timestamp
                FROM logs
                PREWHERE log_type = 255
                WHERE {startWhereClause} JSONExtractUInt(raw_data, 'customMessage') = {{startOp:UInt64}}
            ),
            end_markers AS (
                SELECT
                    tick_number as end_tick_number,
                    log_id as end_log_id
                FROM logs
                PREWHERE log_type = 255
                WHERE JSONExtractUInt(raw_data, 'customMessage') = {{endOp:UInt64}}
            ),
            reward_ranges AS (
                SELECT
                    s.epoch,
                    s.tick_number,
                    s.start_log_id,
                    s.timestamp,
                    min(e.end_log_id) as end_log_id
                FROM start_markers s
                INNER JOIN end_markers e ON e.end_tick_number = s.tick_number
                WHERE e.end_log_id > s.start_log_id
                GROUP BY s.epoch, s.tick_number, s.start_log_id, s.timestamp
            ),
            transfers AS (
                -- IMPORTANT: scope to only the ticks that contain reward distributions.
                -- Without this filter, the CTE materializes every QU_TRANSFER log in the
                -- database (tens of billions of rows) and OOMs the server.
                SELECT
                    tick_number as t_tick_number,
                    log_id as t_log_id,
                    source_address,
                    amount
                FROM logs
                PREWHERE log_type = 0
                  AND tick_number IN (SELECT tick_number FROM reward_ranges)
            )
            SELECT
                dr.epoch,
                any(t.source_address) as contract_address,
                dr.tick_number,
                dr.timestamp,
                sum(t.amount) as total_amount,
                count() as transfer_count
            FROM reward_ranges dr
            INNER JOIN transfers t ON t.t_tick_number = dr.tick_number
            WHERE t.t_log_id > dr.start_log_id AND t.t_log_id < dr.end_log_id
                {contractFilter}
            GROUP BY dr.epoch, dr.tick_number, dr.start_log_id, dr.end_log_id, dr.timestamp
            ORDER BY dr.tick_number DESC";
        AddParam(cmd, "startOp", LogTypes.CustomMessageOpStartDistributeRewards);
        AddParam(cmd, "endOp", LogTypes.CustomMessageOpEndDistributeRewards);

        var items = new List<RewardDistributionDto>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var totalAmount = ToUInt64(reader.GetValue(4));
            var amountPerShare = (decimal)totalAmount / LogTypes.NumberOfComputors;

            items.Add(new RewardDistributionDto(
                reader.GetFieldValue<uint>(0),
                reader.GetString(1),
                null, // Contract name resolved by frontend
                reader.GetFieldValue<ulong>(2),
                totalAmount,
                amountPerShare,
                Convert.ToUInt32(reader.GetValue(5)),
                reader.GetDateTime(3)
            ));
        }

        return items;
    }

    private async Task<(List<RewardDistributionDto> Distributions, long TotalCount, ulong TotalAllTimeDistributed)>
        GetRewardDistributionsPaginatedAsync(string contractAddress, int limit, int offset, CancellationToken ct)
    {
        // Query to find reward distributions for a specific contract address with pagination
        // Uses same logic as GetRewardDistributionsAsync but with COUNT and LIMIT/OFFSET
        await using var cmd = _connection.CreateCommand();
        AddParam(cmd, "contractAddr", contractAddress);
        cmd.CommandText = $@"
            WITH start_markers AS (
                SELECT
                    epoch,
                    tick_number,
                    log_id as start_log_id,
                    timestamp
                FROM logs
                PREWHERE log_type = 255
                WHERE JSONExtractUInt(raw_data, 'customMessage') = {{startOp:UInt64}}
            ),
            end_markers AS (
                SELECT
                    tick_number as end_tick_number,
                    log_id as end_log_id
                FROM logs
                PREWHERE log_type = 255
                WHERE JSONExtractUInt(raw_data, 'customMessage') = {{endOp:UInt64}}
            ),
            reward_ranges AS (
                SELECT
                    s.epoch,
                    s.tick_number,
                    s.start_log_id,
                    s.timestamp,
                    min(e.end_log_id) as end_log_id
                FROM start_markers s
                INNER JOIN end_markers e ON e.end_tick_number = s.tick_number
                WHERE e.end_log_id > s.start_log_id
                GROUP BY s.epoch, s.tick_number, s.start_log_id, s.timestamp
            ),
            transfers AS (
                -- Scope to ticks that contain reward distributions (huge memory win at scale)
                SELECT
                    tick_number as t_tick_number,
                    log_id as t_log_id,
                    source_address,
                    amount
                FROM logs
                PREWHERE source_address = {{contractAddr:String}} AND log_type = 0
                  AND tick_number IN (SELECT tick_number FROM reward_ranges)
            ),
            aggregated AS (
                SELECT
                    dr.epoch,
                    any(t.source_address) as contract_address,
                    dr.tick_number,
                    dr.timestamp,
                    sum(t.amount) as total_amount,
                    count() as transfer_count
                FROM reward_ranges dr
                INNER JOIN transfers t ON t.t_tick_number = dr.tick_number
                WHERE t.t_log_id > dr.start_log_id AND t.t_log_id < dr.end_log_id
                GROUP BY dr.epoch, dr.tick_number, dr.start_log_id, dr.end_log_id, dr.timestamp
            )
            SELECT
                epoch,
                contract_address,
                tick_number,
                timestamp,
                total_amount,
                transfer_count,
                count() OVER () as total_count,
                sum(total_amount) OVER () as total_all_time
            FROM aggregated
            ORDER BY tick_number DESC
            LIMIT {{lim:UInt32}} OFFSET {{off:UInt32}}";
        AddParam(cmd, "lim", (uint)limit);
        AddParam(cmd, "off", (uint)offset);
        AddParam(cmd, "startOp", LogTypes.CustomMessageOpStartDistributeRewards);
        AddParam(cmd, "endOp", LogTypes.CustomMessageOpEndDistributeRewards);

        var items = new List<RewardDistributionDto>();
        long totalCount = 0;
        ulong totalAllTimeDistributed = 0;

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var totalAmount = ToUInt64(reader.GetValue(4));
            var amountPerShare = (decimal)totalAmount / LogTypes.NumberOfComputors;

            items.Add(new RewardDistributionDto(
                reader.GetFieldValue<uint>(0),
                reader.GetString(1),
                null, // Contract name resolved by frontend
                reader.GetFieldValue<ulong>(2),
                totalAmount,
                amountPerShare,
                Convert.ToUInt32(reader.GetValue(5)),
                reader.GetDateTime(3)
            ));

            // These are the same for all rows due to window functions
            totalCount = Convert.ToInt64(reader.GetValue(6));
            totalAllTimeDistributed = ToUInt64(reader.GetValue(7));
        }

        return (items, totalCount, totalAllTimeDistributed);
    }

    // =====================================================
    // ANALYTICS - TOP ADDRESSES, FLOW, SC USAGE
    // =====================================================

    /// <summary>
    /// Get top addresses by volume (sent + received)
    /// </summary>
    public async Task<List<TopAddressDto>> GetTopAddressesByVolumeAsync(
        int limit = 20, uint? epoch = null, CancellationToken ct = default)
    {
        var epochFilterAnd = epoch.HasValue ? $"AND epoch = {{epoch:UInt32}}" : "";

        await using var cmd = _connection.CreateCommand();
        if (epoch.HasValue)
            AddParam(cmd, "epoch", epoch.Value);
        cmd.CommandText = $@"
            WITH sent AS (
                SELECT
                    source_address as address,
                    sum(amount) as sent_volume,
                    count() as sent_count
                FROM logs
                PREWHERE log_type = 0
                WHERE source_address != '' {epochFilterAnd}
                GROUP BY source_address
            ),
            received AS (
                SELECT
                    dest_address as address,
                    sum(amount) as received_volume,
                    count() as received_count
                FROM logs
                PREWHERE log_type = 0
                WHERE dest_address != '' {epochFilterAnd}
                GROUP BY dest_address
            )
            SELECT
                coalesce(s.address, r.address) as address,
                coalesce(s.sent_volume, 0) as sent_volume,
                coalesce(r.received_volume, 0) as received_volume,
                coalesce(s.sent_volume, 0) + coalesce(r.received_volume, 0) as total_volume,
                coalesce(s.sent_count, 0) as sent_count,
                coalesce(r.received_count, 0) as received_count,
                coalesce(s.sent_count, 0) + coalesce(r.received_count, 0) as total_count
            FROM sent s
            FULL OUTER JOIN received r ON s.address = r.address
            ORDER BY total_volume DESC
            LIMIT {{lim:UInt32}}";
        AddParam(cmd, "lim", (uint)limit);

        var items = new List<TopAddressDto>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var address = reader.GetString(0);
            var label = _labelService.GetAddressInfo(address);

            items.Add(new TopAddressDto(
                address,
                label?.Label,
                label?.Type.ToString().ToLowerInvariant(),
                ToUInt64(reader.GetValue(1)),
                ToUInt64(reader.GetValue(2)),
                ToUInt64(reader.GetValue(3)),
                Convert.ToUInt32(reader.GetValue(4)),
                Convert.ToUInt32(reader.GetValue(5)),
                Convert.ToUInt32(reader.GetValue(6))
            ));
        }

        return items;
    }

    /// <summary>
    /// Get transaction flow for a specific address (top counterparties)
    /// </summary>
    public async Task<AddressFlowDto> GetAddressFlowAsync(
        string address, int limit = 10, CancellationToken ct = default)
    {
        // Get top senders TO this address
        await using var inboundCmd = _connection.CreateCommand();
        inboundCmd.CommandText = $@"
            SELECT
                source_address,
                sum(amount) as total_amount,
                count() as tx_count
            FROM logs
            PREWHERE log_type = 0
            WHERE dest_address = {{addr:String}} AND source_address != ''
            GROUP BY source_address
            ORDER BY total_amount DESC
            LIMIT {{lim:UInt32}}";
        AddParam(inboundCmd, "addr", address);
        AddParam(inboundCmd, "lim", (uint)limit);

        var inbound = new List<FlowNodeDto>();
        await using var inReader = await inboundCmd.ExecuteReaderAsync(ct);
        while (await inReader.ReadAsync(ct))
        {
            var sourceAddress = inReader.GetString(0);
            var label = _labelService.GetAddressInfo(sourceAddress);
            inbound.Add(new FlowNodeDto(
                sourceAddress,
                label?.Label,
                label?.Type.ToString().ToLowerInvariant(),
                Convert.ToUInt64(inReader.GetValue(1)),
                Convert.ToUInt32(inReader.GetValue(2))
            ));
        }

        // Get top receivers FROM this address
        await using var outboundCmd = _connection.CreateCommand();
        outboundCmd.CommandText = $@"
            SELECT
                dest_address,
                sum(amount) as total_amount,
                count() as tx_count
            FROM logs
            PREWHERE log_type = 0
            WHERE source_address = {{addr:String}} AND dest_address != ''
            GROUP BY dest_address
            ORDER BY total_amount DESC
            LIMIT {{lim:UInt32}}";
        AddParam(outboundCmd, "addr", address);
        AddParam(outboundCmd, "lim", (uint)limit);

        var outbound = new List<FlowNodeDto>();
        await using var outReader = await outboundCmd.ExecuteReaderAsync(ct);
        while (await outReader.ReadAsync(ct))
        {
            var destAddress = outReader.GetString(0);
            var label = _labelService.GetAddressInfo(destAddress);
            outbound.Add(new FlowNodeDto(
                destAddress,
                label?.Label,
                label?.Type.ToString().ToLowerInvariant(),
                Convert.ToUInt64(outReader.GetValue(1)),
                Convert.ToUInt32(outReader.GetValue(2))
            ));
        }

        var addressLabel = _labelService.GetAddressInfo(address);
        return new AddressFlowDto(
            address,
            addressLabel?.Label,
            addressLabel?.Type.ToString().ToLowerInvariant(),
            inbound,
            outbound
        );
    }

    /// <summary>
    /// Get smart contract usage statistics
    /// </summary>
    public async Task<List<SmartContractUsageDto>> GetSmartContractUsageAsync(
        uint? epoch = null, CancellationToken ct = default)
    {
        var epochFilter = epoch.HasValue ? $"AND epoch = {{epoch:UInt32}}" : "";

        await using var cmd = _connection.CreateCommand();
        if (epoch.HasValue)
            AddParam(cmd, "epoch", epoch.Value);
        cmd.CommandText = $@"
            SELECT
                to_address,
                count() as call_count,
                sum(amount) as total_amount,
                uniq(from_address) as unique_callers
            FROM transactions
            WHERE input_type > 0 {epochFilter}
            GROUP BY to_address
            ORDER BY call_count DESC
            LIMIT 50";

        var items = new List<SmartContractUsageDto>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var contractAddress = reader.GetString(0);
            var label = _labelService.GetAddressInfo(contractAddress);

            // Only include known smart contracts
            if (label?.Type == AddressType.SmartContract)
            {
                items.Add(new SmartContractUsageDto(
                    contractAddress,
                    label.Label,
                    label.ContractIndex,
                    ToUInt64(reader.GetValue(1)),
                    ToUInt64(reader.GetValue(2)),
                    Convert.ToUInt32(reader.GetValue(3))
                ));
            }
        }

        return items;
    }

    // =====================================================
    // RICH LIST & SUPPLY DASHBOARD
    // =====================================================

    /// <summary>
    /// Get rich list (top holders by balance) using spectrum snapshot + transfer deltas
    /// </summary>
    public async Task<RichListDto> GetRichListAsync(int page = 1, int limit = 50, CancellationToken ct = default)
    {
        var hasSnapshots = await HasBalanceSnapshotsAsync(ct);
        var offset = (page - 1) * limit;

        // Get snapshot epoch
        uint snapshotEpoch = 0;
        if (hasSnapshots)
        {
            await using var epochCmd = _connection.CreateCommand();
            epochCmd.CommandText = "SELECT max(epoch) FROM spectrum_imports";
            var epochResult = await epochCmd.ExecuteScalarAsync(ct);
            if (epochResult != null && epochResult != DBNull.Value)
                snapshotEpoch = Convert.ToUInt32(epochResult);
        }

        string balanceCte;
        if (hasSnapshots)
        {
            balanceCte = @"
                WITH
                latest_snapshot AS (
                    SELECT max(epoch) as epoch, max(tick_number) as tick_number
                    FROM spectrum_imports
                ),
                snapshot_balances AS (
                    SELECT address, balance as snapshot_balance
                    FROM balance_snapshots
                    WHERE epoch = (SELECT epoch FROM latest_snapshot)
                ),
                transfer_deltas AS (
                    SELECT
                        address,
                        sum(incoming) - sum(outgoing) as delta
                    FROM (
                        SELECT dest_address as address, toInt64(amount) as incoming, 0 as outgoing
                        FROM logs
                        PREWHERE log_type = 0
                        WHERE dest_address != ''
                          AND tick_number > (SELECT tick_number FROM latest_snapshot)
                        UNION ALL
                        SELECT source_address as address, 0 as incoming, toInt64(amount) as outgoing
                        FROM logs
                        PREWHERE log_type = 0
                        WHERE source_address != ''
                          AND tick_number > (SELECT tick_number FROM latest_snapshot)
                    )
                    GROUP BY address
                ),
                current_balances AS (
                    SELECT
                        coalesce(s.address, d.address) as address,
                        coalesce(s.snapshot_balance, 0) + coalesce(d.delta, 0) as balance
                    FROM snapshot_balances s
                    FULL OUTER JOIN transfer_deltas d ON s.address = d.address
                    HAVING balance > 0
                )";
        }
        else
        {
            balanceCte = @"
                WITH current_balances AS (
                    SELECT
                        address,
                        sum(incoming) - sum(outgoing) as balance
                    FROM (
                        SELECT dest_address as address, toInt64(amount) as incoming, 0 as outgoing
                        FROM logs PREWHERE log_type = 0 WHERE dest_address != ''
                        UNION ALL
                        SELECT source_address as address, 0 as incoming, toInt64(amount) as outgoing
                        FROM logs PREWHERE log_type = 0 WHERE source_address != ''
                    )
                    GROUP BY address
                    HAVING balance > 0
                )";
        }

        // Get total count and balance
        await using var countCmd = _connection.CreateCommand();
        countCmd.CommandText = $@"
            {balanceCte}
            SELECT count() as total_count, sum(balance) as total_balance
            FROM current_balances";

        ulong totalCount = 0;
        decimal totalBalance = 0;
        await using (var reader = await countCmd.ExecuteReaderAsync(ct))
        {
            if (await reader.ReadAsync(ct))
            {
                totalCount = ToUInt64(reader.GetValue(0));
                totalBalance = ToDecimal(reader.GetValue(1));
            }
        }

        // Get paginated entries
        await using var listCmd = _connection.CreateCommand();
        listCmd.CommandText = $@"
            {balanceCte}
            SELECT address, balance
            FROM current_balances
            ORDER BY balance DESC
            LIMIT {{lim:UInt32}} OFFSET {{off:UInt32}}";
        AddParam(listCmd, "lim", (uint)limit);
        AddParam(listCmd, "off", (uint)offset);

        var entries = new List<RichListEntryDto>();
        var rank = offset + 1;
        await using (var reader = await listCmd.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                var addr = reader.GetString(0);
                var balance = ToDecimal(reader.GetValue(1));
                var info = _labelService.GetAddressInfo(addr);
                var pct = totalBalance > 0 ? balance / totalBalance * 100 : 0;

                entries.Add(new RichListEntryDto(
                    rank++,
                    addr,
                    info?.Label,
                    info?.Type.ToString().ToLowerInvariant(),
                    balance,
                    FormatQubicAmount(balance),
                    Math.Round(pct, 4)
                ));
            }
        }

        var totalPages = totalCount > 0 ? (int)Math.Ceiling((double)totalCount / limit) : 1;

        return new RichListDto(entries, page, limit, totalCount, totalPages, totalBalance, snapshotEpoch);
    }

    /// <summary>
    /// Get supply dashboard data (circulating supply, burns, emissions)
    /// </summary>
    private static readonly decimal IssuanceRatePerEpoch = Qubic.Core.QubicConstants.IssuanceRate;
    private static readonly decimal MaxSupply = Qubic.Core.QubicConstants.MaxSupply;
    private static readonly string ArbAddress = Qubic.Core.QubicConstants.ArbitratorIdentity;

    public async Task<SupplyDashboardDto> GetSupplyDashboardAsync(CancellationToken ct = default)
    {
        // All queries read from pre-computed tables — no heavy on-the-fly computation
        var supplyTask = Task.Run(async () =>
        {
            await using var cmd = _connection.CreateCommand();
            cmd.CommandText = @"
                SELECT epoch, total_balance
                FROM spectrum_imports
                ORDER BY epoch DESC
                LIMIT 1";
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            if (await reader.ReadAsync(ct))
                return (Convert.ToUInt32(reader.GetValue(0)), ToDecimal(reader.GetValue(1)));
            return ((uint)0, 0m);
        }, ct);

        // Read persisted emission breakdown (last 50 epochs)
        var emissionTask = Task.Run(async () =>
        {
            await using var cmd = _connection.CreateCommand();
            cmd.CommandText = @"
                SELECT epoch, computor_emission, computor_count, arb_revenue, donation_total, donations
                FROM epoch_emission_stats FINAL
                ORDER BY epoch DESC
                LIMIT 50";
            var items = new List<EmissionDataPointDto>();
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                var donationsJson = reader.GetString(5);
                var donations = DeserializeDonations(donationsJson);

                items.Add(new EmissionDataPointDto(
                    Convert.ToUInt32(reader.GetValue(0)),
                    ToDecimal(reader.GetValue(1)),
                    ToDecimal(reader.GetValue(3)),
                    donations,
                    ToDecimal(reader.GetValue(4)),
                    Convert.ToInt32(reader.GetValue(2))
                ));
            }
            return items;
        }, ct);

        var epochCountTask = Task.Run(async () =>
        {
            await using var cmd = _connection.CreateCommand();
            cmd.CommandText = "SELECT max(epoch) FROM epoch_meta";
            return Convert.ToUInt32(await cmd.ExecuteScalarAsync(ct));
        }, ct);

        var burnHistTask = Task.Run(async () =>
        {
            await using var cmd = _connection.CreateCommand();
            cmd.CommandText = @"
                SELECT epoch, snapshot_at, burn_amount, burn_count
                FROM burn_stats_history FINAL
                ORDER BY snapshot_at DESC
                LIMIT 50";
            var items = new List<BurnDataPointDto>();
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                items.Add(new BurnDataPointDto(
                    Convert.ToUInt32(reader.GetValue(0)),
                    reader.GetDateTime(1),
                    ToUInt64(reader.GetValue(2)),
                    ToUInt64(reader.GetValue(3))
                ));
            }
            return items;
        }, ct);

        await Task.WhenAll(supplyTask, emissionTask, epochCountTask, burnHistTask);

        var (snapshotEpoch, circulatingSupply) = supplyTask.Result;
        var emissionHistory = emissionTask.Result;
        var epochCount = epochCountTask.Result;
        var burnHistory = burnHistTask.Result;

        var totalEmitted = epochCount * IssuanceRatePerEpoch;
        var totalBurned = totalEmitted - circulatingSupply;
        var latestEpochEmission = emissionHistory.Count > 0 ? emissionHistory[0].ComputorEmission : 0m;
        var supplyCapProgress = circulatingSupply / MaxSupply * 100m;

        return new SupplyDashboardDto(
            circulatingSupply,
            totalEmitted,
            totalBurned,
            latestEpochEmission,
            epochCount,
            snapshotEpoch,
            MaxSupply,
            supplyCapProgress,
            emissionHistory,
            burnHistory
        );
    }

    private static List<EmissionDonationDto> DeserializeDonations(string json)
    {
        if (string.IsNullOrEmpty(json) || json == "[]")
            return new List<EmissionDonationDto>();
        try
        {
            var items = System.Text.Json.JsonSerializer.Deserialize<List<EmissionDonationDto>>(json);
            return items ?? new List<EmissionDonationDto>();
        }
        catch
        {
            return new List<EmissionDonationDto>();
        }
    }

    /// <summary>
    /// Backfill epoch_emission_stats for all completed epochs that have emission data but no persisted stats.
    /// Computes per-epoch: computor emission, ARB revenue, and individual donation amounts.
    /// </summary>
    public async Task<(int Backfilled, List<uint> Epochs)> BackfillEmissionStatsAsync(
        List<BobProxyService.RevenueDonationEntry> donationTable,
        CancellationToken ct = default)
    {
        var donationAddresses = donationTable
            .Select(d => d.Address)
            .ToHashSet(StringComparer.OrdinalIgnoreCase);

        var targetAddresses = new HashSet<string>(donationAddresses, StringComparer.OrdinalIgnoreCase) { ArbAddress };
        var targetAddressesIn = string.Join("', '", targetAddresses.Select(EscapeSql));

        var currentEpoch = await GetCurrentEpochAsync(ct);
        if (currentEpoch == null) return (0, new List<uint>());

        // Get epochs that have emission data
        await using var emissionCmd = _connection.CreateCommand();
        emissionCmd.CommandText = "SELECT DISTINCT epoch FROM emission_imports ORDER BY epoch";
        var emissionEpochs = new List<uint>();
        await using (var reader = await emissionCmd.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
                emissionEpochs.Add(reader.GetFieldValue<uint>(0));
        }

        // Get already-persisted epochs
        await using var existingCmd = _connection.CreateCommand();
        existingCmd.CommandText = "SELECT epoch FROM epoch_emission_stats";
        var persisted = new HashSet<uint>();
        await using (var reader = await existingCmd.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
                persisted.Add(reader.GetFieldValue<uint>(0));
        }

        var backfilled = new List<uint>();

        foreach (var epoch in emissionEpochs)
        {
            if (ct.IsCancellationRequested) break;
            if (persisted.Contains(epoch)) continue;
            // Skip current epoch — it's still in progress
            if (epoch >= currentEpoch.Value) continue;

            // Get computor emission total
            await using var compCmd = _connection.CreateCommand();
            compCmd.CommandText = @"
                SELECT sum(emission_amount), count()
                FROM computor_emissions
                WHERE epoch = {epoch:UInt32}";
            AddParam(compCmd, "epoch", epoch);
            decimal computorEmission = 0;
            int computorCount = 0;
            await using (var reader = await compCmd.ExecuteReaderAsync(ct))
            {
                if (await reader.ReadAsync(ct))
                {
                    computorEmission = ToDecimal(reader.GetValue(0));
                    computorCount = Convert.ToInt32(reader.GetValue(1));
                }
            }

            // Get ARB + donation transfers from emission tick
            await using var transferCmd = _connection.CreateCommand();
            transferCmd.CommandText = $@"
                SELECT l.dest_address, sum(l.amount) as total_amount
                FROM logs l
                WHERE l.tick_number IN (
                    SELECT emission_tick FROM emission_imports WHERE epoch = {{epoch:UInt32}}
                )
                AND l.source_address = {{burnAddr:String}}
                AND l.log_type = 0
                AND l.dest_address IN ('{targetAddressesIn}')
                GROUP BY l.dest_address";
            AddParam(transferCmd, "epoch", epoch);
            AddParam(transferCmd, "burnAddr", AddressLabelService.BurnAddress);

            var arbRevenue = 0m;
            var donations = new List<EmissionDonationDto>();

            await using (var reader = await transferCmd.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                {
                    var address = reader.GetString(0);
                    var amount = ToDecimal(reader.GetValue(1));
                    if (string.Equals(address, ArbAddress, StringComparison.OrdinalIgnoreCase))
                        arbRevenue = amount;
                    else if (donationAddresses.Contains(address))
                    {
                        var label = _labelService.GetLabel(address);
                        donations.Add(new EmissionDonationDto(address, label, amount));
                    }
                }
            }

            // Fallback if no emission tick logs found
            if (arbRevenue == 0 && donations.Count == 0)
                arbRevenue = IssuanceRatePerEpoch - computorEmission;

            var donationTotal = donations.Sum(d => d.Amount);
            var donationsJson = System.Text.Json.JsonSerializer.Serialize(donations);

            await using var insertCmd = _connection.CreateCommand();
            insertCmd.CommandText = @"
                INSERT INTO epoch_emission_stats
                (epoch, computor_emission, computor_count, arb_revenue, donation_total, donations)
                VALUES
                ({epoch:UInt32}, {computorEmission:Float64}, {computorCount:Int32}, {arbRevenue:Float64}, {donationTotal:Float64}, {donJson:String})";
            AddParam(insertCmd, "epoch", epoch);
            AddParam(insertCmd, "computorEmission", (double)computorEmission);
            AddParam(insertCmd, "computorCount", computorCount);
            AddParam(insertCmd, "arbRevenue", (double)arbRevenue);
            AddParam(insertCmd, "donationTotal", (double)donationTotal);
            AddParam(insertCmd, "donJson", donationsJson);

            await insertCmd.ExecuteNonQueryAsync(ct);
            backfilled.Add(epoch);
        }

        return (backfilled.Count, backfilled);
    }

    /// <summary>
    /// Compute and persist emission stats for a single epoch.
    /// Returns true if stats were persisted (or already existed).
    /// </summary>
    public async Task<bool> PersistSingleEpochEmissionStatsAsync(
        uint epoch,
        List<BobProxyService.RevenueDonationEntry> donationTable,
        CancellationToken ct = default)
    {
        // Check if already persisted
        await using var checkCmd = _connection.CreateCommand();
        checkCmd.CommandText = "SELECT count() FROM epoch_emission_stats WHERE epoch = {epoch:UInt32}";
        AddParam(checkCmd, "epoch", epoch);
        var existing = Convert.ToInt64(await checkCmd.ExecuteScalarAsync(ct));
        if (existing > 0)
        {
            _logger.LogDebug("Emission stats already persisted for epoch {Epoch}", epoch);
            return true;
        }

        var donationAddresses = donationTable
            .Select(d => d.Address)
            .ToHashSet(StringComparer.OrdinalIgnoreCase);

        var targetAddresses = new HashSet<string>(donationAddresses, StringComparer.OrdinalIgnoreCase) { ArbAddress };
        var targetAddressesIn = string.Join("', '", targetAddresses.Select(EscapeSql));

        // Get computor emission total
        await using var compCmd = _connection.CreateCommand();
        compCmd.CommandText = @"
            SELECT sum(emission_amount), count()
            FROM computor_emissions
            WHERE epoch = {epoch:UInt32}";
        AddParam(compCmd, "epoch", epoch);
        decimal computorEmission = 0;
        int computorCount = 0;
        await using (var reader = await compCmd.ExecuteReaderAsync(ct))
        {
            if (await reader.ReadAsync(ct))
            {
                computorEmission = ToDecimal(reader.GetValue(0));
                computorCount = Convert.ToInt32(reader.GetValue(1));
            }
        }

        if (computorCount == 0)
        {
            _logger.LogWarning("No computor emissions found for epoch {Epoch}, skipping emission stats", epoch);
            return false;
        }

        // Get ARB + donation transfers from emission tick
        await using var transferCmd = _connection.CreateCommand();
        transferCmd.CommandText = $@"
            SELECT l.dest_address, sum(l.amount) as total_amount
            FROM logs l
            WHERE l.tick_number IN (
                SELECT emission_tick FROM emission_imports WHERE epoch = {{epoch:UInt32}}
            )
            AND l.source_address = {{burnAddr:String}}
            AND l.log_type = 0
            AND l.dest_address IN ('{targetAddressesIn}')
            GROUP BY l.dest_address";
        AddParam(transferCmd, "epoch", epoch);
        AddParam(transferCmd, "burnAddr", AddressLabelService.BurnAddress);

        var arbRevenue = 0m;
        var donations = new List<EmissionDonationDto>();

        await using (var reader = await transferCmd.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                var address = reader.GetString(0);
                var amount = ToDecimal(reader.GetValue(1));
                if (string.Equals(address, ArbAddress, StringComparison.OrdinalIgnoreCase))
                    arbRevenue = amount;
                else if (donationAddresses.Contains(address))
                {
                    var label = _labelService.GetLabel(address);
                    donations.Add(new EmissionDonationDto(address, label, amount));
                }
            }
        }

        // Fallback if no emission tick logs found
        if (arbRevenue == 0 && donations.Count == 0)
            arbRevenue = IssuanceRatePerEpoch - computorEmission;

        var donationTotal = donations.Sum(d => d.Amount);
        var donationsJson = System.Text.Json.JsonSerializer.Serialize(donations);

        await using var insertCmd = _connection.CreateCommand();
        insertCmd.CommandText = @"
            INSERT INTO epoch_emission_stats
            (epoch, computor_emission, computor_count, arb_revenue, donation_total, donations)
            VALUES
            ({epoch:UInt32}, {computorEmission:Float64}, {computorCount:Int32}, {arbRevenue:Float64}, {donationTotal:Float64}, {donJson:String})";
        AddParam(insertCmd, "epoch", epoch);
        AddParam(insertCmd, "computorEmission", (double)computorEmission);
        AddParam(insertCmd, "computorCount", computorCount);
        AddParam(insertCmd, "arbRevenue", (double)arbRevenue);
        AddParam(insertCmd, "donationTotal", (double)donationTotal);
        AddParam(insertCmd, "donJson", donationsJson);

        await insertCmd.ExecuteNonQueryAsync(ct);
        _logger.LogInformation("Persisted emission stats for epoch {Epoch}: computor={Computor}, arb={Arb}, donations={Donations}",
            epoch, computorEmission, arbRevenue, donationTotal);
        return true;
    }

    /// <summary>
    /// Get only the first-seen data from address_first_seen (cheap, pre-computed).
    /// </summary>
    public async Task<(ulong? Tick, DateTime? Timestamp, uint? Epoch)> GetAddressFirstSeenAsync(
        string address, CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"
            SELECT
                min(first_tick) as first_tick,
                min(first_timestamp) as first_timestamp,
                min(first_epoch) as first_epoch
            FROM address_first_seen FINAL
            WHERE address = {addr:String}";
        AddParam(cmd, "addr", address);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (await reader.ReadAsync(ct) && !reader.IsDBNull(0))
            return (ToUInt64(reader.GetValue(0)), reader.GetDateTime(1), Convert.ToUInt32(reader.GetValue(2)));
        return (null, null, null);
    }

    /// <summary>
    /// Look up timestamp and epoch for a single tick number (PK lookup, very fast).
    /// </summary>
    public async Task<(DateTime? Timestamp, uint? Epoch)> GetTickTimestampAndEpochAsync(
        uint tickNumber, CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = "SELECT timestamp, epoch FROM ticks WHERE tick_number = {tick:UInt64} LIMIT 1";
        AddParam(cmd, "tick", (ulong)tickNumber);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (await reader.ReadAsync(ct))
            return (reader.GetDateTime(0), Convert.ToUInt32(reader.GetValue(1)));
        return (null, null);
    }

    /// <summary>
    /// Get address activity range (first seen / last seen)
    /// </summary>
    public async Task<AddressActivityRangeDto> GetAddressActivityRangeAsync(
        string address, CancellationToken ct = default)
    {
        // Create both commands before parallel execution
        await using var firstCmd = _connection.CreateCommand();
        firstCmd.CommandText = $@"
            SELECT
                min(first_tick) as first_tick,
                min(first_timestamp) as first_timestamp,
                min(first_epoch) as first_epoch
            FROM address_first_seen FINAL
            WHERE address = {{addr:String}}";
        AddParam(firstCmd, "addr", address);

        await using var lastCmd = _connection.CreateCommand();
        // Split OR into UNION so each branch uses its own bloom_filter index
        lastCmd.CommandText = $@"
            SELECT
                max(last_tick) as last_tick,
                max(last_timestamp) as last_timestamp,
                max(last_epoch) as last_epoch
            FROM (
                SELECT max(tick_number) as last_tick, max(timestamp) as last_timestamp, max(epoch) as last_epoch
                FROM logs PREWHERE source_address = {{addr:String}}
                UNION ALL
                SELECT max(tick_number) as last_tick, max(timestamp) as last_timestamp, max(epoch) as last_epoch
                FROM logs PREWHERE dest_address = {{addr:String}}
            )";
        AddParam(lastCmd, "addr", address);

        // Run first-seen and last-seen queries in parallel
        var firstTask = Task.Run(async () =>
        {
            await using var reader = await firstCmd.ExecuteReaderAsync(ct);
            if (await reader.ReadAsync(ct) && !reader.IsDBNull(0))
                return (ToUInt64(reader.GetValue(0)), (DateTime?)reader.GetDateTime(1), (uint?)Convert.ToUInt32(reader.GetValue(2)));
            return ((ulong?)null, (DateTime?)null, (uint?)null);
        }, ct);

        var lastTask = Task.Run(async () =>
        {
            await using var reader = await lastCmd.ExecuteReaderAsync(ct);
            if (await reader.ReadAsync(ct) && !reader.IsDBNull(0))
            {
                var tick = ToUInt64(reader.GetValue(0));
                if (tick > 0)
                    return (tick, (DateTime?)reader.GetDateTime(1), (uint?)Convert.ToUInt32(reader.GetValue(2)));
            }
            return ((ulong?)null, (DateTime?)null, (uint?)null);
        }, ct);

        await Task.WhenAll(firstTask, lastTask);
        var (firstTick, firstTimestamp, firstEpoch) = firstTask.Result;
        var (lastTick, lastTimestamp, lastEpoch) = lastTask.Result;

        return new AddressActivityRangeDto(
            firstTick, firstTimestamp, firstEpoch,
            lastTick, lastTimestamp, lastEpoch);
    }

    /// <summary>
    /// Get epoch countdown information (current epoch, average duration, estimated end)
    /// </summary>
    public async Task<EpochCountdownDto?> GetEpochCountdownInfoAsync(CancellationToken ct = default)
    {
        // Get current epoch and latest tick
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"
            SELECT epoch, max(tick_number) as max_tick
            FROM ticks
            GROUP BY epoch
            ORDER BY epoch DESC
            LIMIT 1";

        uint currentEpoch;
        ulong currentTick;
        await using (var reader = await cmd.ExecuteReaderAsync(ct))
        {
            if (!await reader.ReadAsync(ct))
                return null;
            currentEpoch = Convert.ToUInt32(reader.GetValue(0));
            currentTick = ToUInt64(reader.GetValue(1));
        }

        // Epochs are fixed: Wednesday 12:00 UTC to Wednesday 12:00 UTC
        var now = DateTime.UtcNow;
        var epochStart = GetCurrentWednesdayNoon(now);
        var epochEnd = epochStart.AddDays(7);
        var durationMs = TimeSpan.FromDays(7).TotalMilliseconds;

        return new EpochCountdownDto(
            currentEpoch,
            epochStart,
            durationMs,
            epochEnd,
            currentTick);
    }

    /// <summary>
    /// Get the most recent Wednesday 12:00 UTC at or before the given time.
    /// </summary>
    private static DateTime GetCurrentWednesdayNoon(DateTime utcNow)
    {
        // Find the most recent Wednesday 12:00 UTC
        var candidate = utcNow.Date.AddHours(12); // today at 12:00 UTC

        // Walk back to Wednesday
        while (candidate.DayOfWeek != DayOfWeek.Wednesday)
            candidate = candidate.AddDays(-1);

        // If that Wednesday noon is in the future, go back one week
        if (candidate > utcNow)
            candidate = candidate.AddDays(-7);

        return candidate;
    }

    // =====================================================
    // GLASSNODE-STYLE ANALYTICS
    // =====================================================

    /// <summary>
    /// Get active address trends over time (daily/epoch)
    /// </summary>
    public async Task<List<ActiveAddressTrendDto>> GetActiveAddressTrendsAsync(
        string period = "epoch", int limit = 50, CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();

        if (period == "daily")
        {
            cmd.CommandText = $@"
                SELECT
                    date,
                    uniqIf(addr, is_sender = 1) as unique_senders,
                    uniqIf(addr, is_sender = 0) as unique_receivers,
                    uniq(addr) as total_active
                FROM (
                    SELECT toDate(timestamp) as date, source_address as addr, 1 as is_sender
                    FROM logs WHERE log_type = 0
                    UNION ALL
                    SELECT toDate(timestamp) as date, dest_address as addr, 0 as is_sender
                    FROM logs WHERE log_type = 0
                )
                GROUP BY date
                ORDER BY date DESC
                LIMIT {{lim:UInt32}}";
        }
        else
        {
            // By epoch — use network_stats_history which has deduplicated total_active_addresses
            cmd.CommandText = $@"
                SELECT
                    epoch,
                    unique_senders,
                    unique_receivers,
                    total_active_addresses as total_active
                FROM network_stats_history FINAL
                ORDER BY epoch DESC
                LIMIT {{lim:UInt32}}";
        }
        AddParam(cmd, "lim", (uint)limit);

        var items = new List<ActiveAddressTrendDto>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            if (period == "daily")
            {
                items.Add(new ActiveAddressTrendDto(
                    null,
                    reader.GetDateTime(0),
                    ToUInt64(reader.GetValue(1)),
                    ToUInt64(reader.GetValue(2)),
                    ToUInt64(reader.GetValue(3))
                ));
            }
            else
            {
                items.Add(new ActiveAddressTrendDto(
                    reader.GetFieldValue<uint>(0),
                    null,
                    ToUInt64(reader.GetValue(1)),
                    ToUInt64(reader.GetValue(2)),
                    ToUInt64(reader.GetValue(3))
                ));
            }
        }

        // Reverse to get chronological order
        items.Reverse();

        return items;
    }

    /// <summary>
    /// Get new vs returning addresses per epoch
    /// </summary>
    public async Task<List<NewVsReturningDto>> GetNewVsReturningAddressesAsync(
        int limit = 50, CancellationToken ct = default)
    {
        // Use network_stats_history which has pre-computed new/returning counts
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            SELECT
                epoch,
                new_addresses,
                returning_addresses,
                total_active_addresses as total_addresses
            FROM network_stats_history FINAL
            ORDER BY epoch DESC
            LIMIT {{lim:UInt32}}";
        AddParam(cmd, "lim", (uint)limit);

        var items = new List<NewVsReturningDto>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            items.Add(new NewVsReturningDto(
                reader.GetFieldValue<uint>(0),
                ToUInt64(reader.GetValue(1)),
                ToUInt64(reader.GetValue(2)),
                ToUInt64(reader.GetValue(3))
            ));
        }

        items.Reverse();

        return items;
    }

    /// <summary>
    /// Get exchange inflows and outflows
    /// </summary>
    public async Task<ExchangeFlowDto> GetExchangeFlowsAsync(
        int limit = 50, CancellationToken ct = default)
    {
        // Get all exchange addresses from label service
        await _labelService.EnsureFreshDataAsync();
        var exchangeAddresses = _labelService.GetAddressesByType(AddressType.Exchange);

        if (!exchangeAddresses.Any())
        {
            return new ExchangeFlowDto(new List<ExchangeFlowDataPointDto>(), 0, 0);
        }

        var addressList = string.Join("','", exchangeAddresses.Select(e => EscapeSql(e.Address)));

        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            WITH inflows AS (
                SELECT
                    epoch,
                    sum(amount) as inflow_volume,
                    count() as inflow_count
                FROM logs
                PREWHERE log_type = 0
                WHERE amount > 0 AND dest_address IN ('{addressList}')
                GROUP BY epoch
            ),
            outflows AS (
                SELECT
                    epoch,
                    sum(amount) as outflow_volume,
                    count() as outflow_count
                FROM logs
                PREWHERE log_type = 0
                WHERE amount > 0 AND source_address IN ('{addressList}')
                GROUP BY epoch
            )
            SELECT
                coalesce(i.epoch, o.epoch) as epoch,
                coalesce(i.inflow_volume, 0) as inflow_volume,
                coalesce(i.inflow_count, 0) as inflow_count,
                coalesce(o.outflow_volume, 0) as outflow_volume,
                coalesce(o.outflow_count, 0) as outflow_count
            FROM inflows i
            FULL OUTER JOIN outflows o ON i.epoch = o.epoch
            ORDER BY epoch DESC
            LIMIT {{lim:UInt32}}";
        AddParam(cmd, "lim", (uint)limit);

        var items = new List<ExchangeFlowDataPointDto>();
        ulong totalInflow = 0;
        ulong totalOutflow = 0;

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var inflowVolume = ToUInt64(reader.GetValue(1));
            var outflowVolume = ToUInt64(reader.GetValue(3));
            totalInflow += inflowVolume;
            totalOutflow += outflowVolume;

            items.Add(new ExchangeFlowDataPointDto(
                reader.GetFieldValue<uint>(0),
                inflowVolume,
                Convert.ToUInt32(reader.GetValue(2)),
                outflowVolume,
                Convert.ToUInt32(reader.GetValue(4)),
                (long)inflowVolume - (long)outflowVolume
            ));
        }

        items.Reverse();
        var result = new ExchangeFlowDto(items, totalInflow, totalOutflow);

        return result;
    }

    /// <summary>
    /// Get holder distribution (whale analysis)
    /// Uses spectrum snapshot + transfer delta for accurate balances when available,
    /// falls back to transfer-only calculation otherwise.
    /// </summary>
    public async Task<HolderDistributionDto> GetHolderDistributionAsync(CancellationToken ct = default)
    {
        // Check if we have spectrum snapshots available
        var hasSnapshots = await HasBalanceSnapshotsAsync(ct);

        await using var cmd = _connection.CreateCommand();

        if (hasSnapshots)
        {
            // Use spectrum snapshot + delta from transfers since snapshot
            // Formula: Current Balance = Snapshot Balance + (Incoming since snapshot) - (Outgoing since snapshot)
            _logger.LogDebug("Using spectrum snapshot + delta for holder distribution");
            cmd.CommandText = @"
                WITH
                -- Get the latest snapshot epoch and tick
                latest_snapshot AS (
                    SELECT max(epoch) as epoch, max(tick_number) as tick_number
                    FROM spectrum_imports
                ),
                -- Snapshot balances from the latest import
                snapshot_balances AS (
                    SELECT address, balance as snapshot_balance
                    FROM balance_snapshots
                    WHERE epoch = (SELECT epoch FROM latest_snapshot)
                ),
                -- Transfer deltas since the snapshot tick
                transfer_deltas AS (
                    SELECT
                        address,
                        sum(incoming) - sum(outgoing) as delta
                    FROM (
                        SELECT dest_address as address, toInt64(amount) as incoming, 0 as outgoing
                        FROM logs
                        WHERE log_type = 0 AND dest_address != ''
                          AND tick_number > (SELECT tick_number FROM latest_snapshot)
                        UNION ALL
                        SELECT source_address as address, 0 as incoming, toInt64(amount) as outgoing
                        FROM logs
                        WHERE log_type = 0 AND source_address != ''
                          AND tick_number > (SELECT tick_number FROM latest_snapshot)
                    )
                    GROUP BY address
                ),
                -- Combined current balances
                current_balances AS (
                    SELECT
                        coalesce(s.address, d.address) as address,
                        coalesce(s.snapshot_balance, 0) + coalesce(d.delta, 0) as balance
                    FROM snapshot_balances s
                    FULL OUTER JOIN transfer_deltas d ON s.address = d.address
                    HAVING balance > 0
                )
                SELECT
                    countIf(balance >= 100000000000) as whales,
                    countIf(balance >= 20000000000 AND balance < 100000000000) as large,
                    countIf(balance >= 5000000000 AND balance < 20000000000) as medium,
                    countIf(balance >= 500000000 AND balance < 5000000000) as small,
                    countIf(balance < 500000000) as micro,
                    sumIf(balance, balance >= 100000000000) as whale_balance,
                    sumIf(balance, balance >= 20000000000 AND balance < 100000000000) as large_balance,
                    sumIf(balance, balance >= 5000000000 AND balance < 20000000000) as medium_balance,
                    sumIf(balance, balance >= 500000000 AND balance < 5000000000) as small_balance,
                    sumIf(balance, balance < 500000000) as micro_balance,
                    sum(balance) as total_balance,
                    count() as total_holders
                FROM current_balances";
        }
        else
        {
            // Fallback: Calculate balances from all transfer logs
            _logger.LogDebug("No spectrum snapshots available, using transfer-only calculation");
            cmd.CommandText = @"
                WITH balances AS (
                    SELECT
                        address,
                        sum(incoming) - sum(outgoing) as balance
                    FROM (
                        SELECT dest_address as address, toInt64(amount) as incoming, 0 as outgoing
                        FROM logs WHERE log_type = 0 AND dest_address != ''
                        UNION ALL
                        SELECT source_address as address, 0 as incoming, toInt64(amount) as outgoing
                        FROM logs WHERE log_type = 0 AND source_address != ''
                    )
                    GROUP BY address
                    HAVING balance > 0
                )
                SELECT
                    countIf(balance >= 100000000000) as whales,
                    countIf(balance >= 20000000000 AND balance < 100000000000) as large,
                    countIf(balance >= 5000000000 AND balance < 20000000000) as medium,
                    countIf(balance >= 500000000 AND balance < 5000000000) as small,
                    countIf(balance < 500000000) as micro,
                    sumIf(balance, balance >= 100000000000) as whale_balance,
                    sumIf(balance, balance >= 20000000000 AND balance < 100000000000) as large_balance,
                    sumIf(balance, balance >= 5000000000 AND balance < 20000000000) as medium_balance,
                    sumIf(balance, balance >= 500000000 AND balance < 5000000000) as small_balance,
                    sumIf(balance, balance < 500000000) as micro_balance,
                    sum(balance) as total_balance,
                    count() as total_holders
                FROM balances";
        }

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (await reader.ReadAsync(ct))
        {
            var totalBalance = ToDecimal(reader.GetValue(10));

            var result = new HolderDistributionDto(
                new List<HolderBracketDto>
                {
                    new("Whales (≥100B)", ToUInt64(reader.GetValue(0)),
                        ToDecimal(reader.GetValue(5)),
                        totalBalance > 0 ? ToDecimal(reader.GetValue(5)) / totalBalance * 100 : 0),
                    new("Large (20B-100B)", ToUInt64(reader.GetValue(1)),
                        ToDecimal(reader.GetValue(6)),
                        totalBalance > 0 ? ToDecimal(reader.GetValue(6)) / totalBalance * 100 : 0),
                    new("Medium (5B-20B)", ToUInt64(reader.GetValue(2)),
                        ToDecimal(reader.GetValue(7)),
                        totalBalance > 0 ? ToDecimal(reader.GetValue(7)) / totalBalance * 100 : 0),
                    new("Small (500M-5B)", ToUInt64(reader.GetValue(3)),
                        ToDecimal(reader.GetValue(8)),
                        totalBalance > 0 ? ToDecimal(reader.GetValue(8)) / totalBalance * 100 : 0),
                    new("Micro (<500M)", ToUInt64(reader.GetValue(4)),
                        ToDecimal(reader.GetValue(9)),
                        totalBalance > 0 ? ToDecimal(reader.GetValue(9)) / totalBalance * 100 : 0)
                },
                ToUInt64(reader.GetValue(11)),
                totalBalance
            );

            return result;
        }

        return new HolderDistributionDto(new List<HolderBracketDto>(), 0, 0);
    }

    /// <summary>
    /// Check if balance snapshots from spectrum imports are available
    /// </summary>
    private async Task<bool> HasBalanceSnapshotsAsync(CancellationToken ct)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = "SELECT count() FROM spectrum_imports";
        var count = Convert.ToInt64(await cmd.ExecuteScalarAsync(ct));
        return count > 0;
    }

    /// <summary>
    /// Get average transaction size trends
    /// </summary>
    public async Task<List<AvgTxSizeTrendDto>> GetAvgTxSizeTrendsAsync(
        string period = "epoch", int limit = 50, CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();

        if (period == "daily")
        {
            cmd.CommandText = $@"
                SELECT
                    toDate(timestamp) as date,
                    count() as tx_count,
                    sum(amount) as total_volume,
                    avg(amount) as avg_tx_size,
                    median(amount) as median_tx_size
                FROM logs
                WHERE log_type = 0 AND amount > 0
                GROUP BY date
                ORDER BY date DESC
                LIMIT {{lim:UInt32}}";
        }
        else
        {
            cmd.CommandText = $@"
                SELECT
                    epoch,
                    count() as tx_count,
                    sum(amount) as total_volume,
                    avg(amount) as avg_tx_size,
                    median(amount) as median_tx_size
                FROM logs
                WHERE log_type = 0 AND amount > 0
                GROUP BY epoch
                ORDER BY epoch DESC
                LIMIT {{lim:UInt32}}";
        }
        AddParam(cmd, "lim", (uint)limit);

        var items = new List<AvgTxSizeTrendDto>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            if (period == "daily")
            {
                items.Add(new AvgTxSizeTrendDto(
                    null,
                    reader.GetDateTime(0),
                    ToUInt64(reader.GetValue(1)),
                    ToDecimal(reader.GetValue(2)),
                    ToDecimal(reader.GetValue(3)),
                    ToDecimal(reader.GetValue(4))
                ));
            }
            else
            {
                items.Add(new AvgTxSizeTrendDto(
                    reader.GetFieldValue<uint>(0),
                    null,
                    ToUInt64(reader.GetValue(1)),
                    ToDecimal(reader.GetValue(2)),
                    ToDecimal(reader.GetValue(3)),
                    ToDecimal(reader.GetValue(4))
                ));
            }
        }

        items.Reverse();

        return items;
    }

    /// <summary>
    /// Get extended holder distribution with concentration metrics and history
    /// </summary>
    public async Task<HolderDistributionExtendedDto> GetHolderDistributionExtendedAsync(
        int historyLimit = 30, DateTime? from = null, DateTime? to = null, CancellationToken ct = default)
    {
        // Get current distribution with concentration
        var current = await GetHolderDistributionWithConcentrationAsync(ct);

        // Get historical data
        var history = await GetHolderDistributionHistoryAsync(historyLimit, from, to, ct);

        return new HolderDistributionExtendedDto(current, history);
    }

    /// <summary>
    /// Get holder distribution with concentration metrics (top 10/50/100 holders) in a single query pass.
    /// </summary>
    public async Task<HolderDistributionDto> GetHolderDistributionWithConcentrationAsync(CancellationToken ct = default)
    {
        var hasSnapshots = await HasBalanceSnapshotsAsync(ct);

        await using var cmd = _connection.CreateCommand();

        // Single query: brackets + concentration metrics from one current_balances CTE
        if (hasSnapshots)
        {
            cmd.CommandText = @"
                WITH
                latest_snapshot AS (
                    SELECT max(epoch) as epoch, max(tick_number) as tick_number
                    FROM spectrum_imports
                ),
                snapshot_balances AS (
                    SELECT address, balance as snapshot_balance
                    FROM balance_snapshots
                    WHERE epoch = (SELECT epoch FROM latest_snapshot)
                ),
                transfer_deltas AS (
                    SELECT
                        address,
                        sum(incoming) - sum(outgoing) as delta
                    FROM (
                        SELECT dest_address as address, toInt64(amount) as incoming, 0 as outgoing
                        FROM logs
                        PREWHERE log_type = 0
                        WHERE dest_address != ''
                          AND tick_number > (SELECT tick_number FROM latest_snapshot)
                        UNION ALL
                        SELECT source_address as address, 0 as incoming, toInt64(amount) as outgoing
                        FROM logs
                        PREWHERE log_type = 0
                        WHERE source_address != ''
                          AND tick_number > (SELECT tick_number FROM latest_snapshot)
                    )
                    GROUP BY address
                ),
                current_balances AS (
                    SELECT
                        coalesce(s.address, d.address) as address,
                        coalesce(s.snapshot_balance, 0) + coalesce(d.delta, 0) as balance
                    FROM snapshot_balances s
                    FULL OUTER JOIN transfer_deltas d ON s.address = d.address
                    HAVING balance > 0
                ),
                ranked AS (
                    SELECT balance, row_number() OVER (ORDER BY balance DESC) as rank
                    FROM current_balances
                )
                SELECT
                    -- Bracket counts
                    countIf(balance >= 100000000000) as whales,
                    countIf(balance >= 20000000000 AND balance < 100000000000) as large,
                    countIf(balance >= 5000000000 AND balance < 20000000000) as medium,
                    countIf(balance >= 500000000 AND balance < 5000000000) as small,
                    countIf(balance < 500000000) as micro,
                    -- Bracket balances
                    sumIf(balance, balance >= 100000000000) as whale_balance,
                    sumIf(balance, balance >= 20000000000 AND balance < 100000000000) as large_balance,
                    sumIf(balance, balance >= 5000000000 AND balance < 20000000000) as medium_balance,
                    sumIf(balance, balance >= 500000000 AND balance < 5000000000) as small_balance,
                    sumIf(balance, balance < 500000000) as micro_balance,
                    -- Totals
                    sum(balance) as total_balance,
                    count() as total_holders,
                    -- Concentration metrics
                    sumIf(balance, rank <= 10) as top10,
                    sumIf(balance, rank <= 50) as top50,
                    sumIf(balance, rank <= 100) as top100
                FROM ranked";
        }
        else
        {
            cmd.CommandText = @"
                WITH balances AS (
                    SELECT
                        address,
                        sum(incoming) - sum(outgoing) as balance
                    FROM (
                        SELECT dest_address as address, toInt64(amount) as incoming, 0 as outgoing
                        FROM logs PREWHERE log_type = 0 WHERE dest_address != ''
                        UNION ALL
                        SELECT source_address as address, 0 as incoming, toInt64(amount) as outgoing
                        FROM logs PREWHERE log_type = 0 WHERE source_address != ''
                    )
                    GROUP BY address
                    HAVING balance > 0
                ),
                ranked AS (
                    SELECT balance, row_number() OVER (ORDER BY balance DESC) as rank
                    FROM balances
                )
                SELECT
                    countIf(balance >= 100000000000) as whales,
                    countIf(balance >= 20000000000 AND balance < 100000000000) as large,
                    countIf(balance >= 5000000000 AND balance < 20000000000) as medium,
                    countIf(balance >= 500000000 AND balance < 5000000000) as small,
                    countIf(balance < 500000000) as micro,
                    sumIf(balance, balance >= 100000000000) as whale_balance,
                    sumIf(balance, balance >= 20000000000 AND balance < 100000000000) as large_balance,
                    sumIf(balance, balance >= 5000000000 AND balance < 20000000000) as medium_balance,
                    sumIf(balance, balance >= 500000000 AND balance < 5000000000) as small_balance,
                    sumIf(balance, balance < 500000000) as micro_balance,
                    sum(balance) as total_balance,
                    count() as total_holders,
                    sumIf(balance, rank <= 10) as top10,
                    sumIf(balance, rank <= 50) as top50,
                    sumIf(balance, rank <= 100) as top100
                FROM ranked";
        }

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (await reader.ReadAsync(ct))
        {
            var totalBalance = ToDecimal(reader.GetValue(10));
            var top10 = ToDecimal(reader.GetValue(12));
            var top50 = ToDecimal(reader.GetValue(13));
            var top100 = ToDecimal(reader.GetValue(14));

            var concentration = new ConcentrationMetricsDto(
                top10,
                totalBalance > 0 ? top10 / totalBalance * 100 : 0,
                top50,
                totalBalance > 0 ? top50 / totalBalance * 100 : 0,
                top100,
                totalBalance > 0 ? top100 / totalBalance * 100 : 0
            );

            return new HolderDistributionDto(
                new List<HolderBracketDto>
                {
                    new("Whales (≥100B)", ToUInt64(reader.GetValue(0)),
                        ToDecimal(reader.GetValue(5)),
                        totalBalance > 0 ? ToDecimal(reader.GetValue(5)) / totalBalance * 100 : 0),
                    new("Large (20B-100B)", ToUInt64(reader.GetValue(1)),
                        ToDecimal(reader.GetValue(6)),
                        totalBalance > 0 ? ToDecimal(reader.GetValue(6)) / totalBalance * 100 : 0),
                    new("Medium (5B-20B)", ToUInt64(reader.GetValue(2)),
                        ToDecimal(reader.GetValue(7)),
                        totalBalance > 0 ? ToDecimal(reader.GetValue(7)) / totalBalance * 100 : 0),
                    new("Small (500M-5B)", ToUInt64(reader.GetValue(3)),
                        ToDecimal(reader.GetValue(8)),
                        totalBalance > 0 ? ToDecimal(reader.GetValue(8)) / totalBalance * 100 : 0),
                    new("Micro (<500M)", ToUInt64(reader.GetValue(4)),
                        ToDecimal(reader.GetValue(9)),
                        totalBalance > 0 ? ToDecimal(reader.GetValue(9)) / totalBalance * 100 : 0)
                },
                ToUInt64(reader.GetValue(11)),
                totalBalance,
                concentration
            );
        }

        return new HolderDistributionDto(new List<HolderBracketDto>(), 0, 0);
    }

    /// <summary>
    /// Get historical holder distribution data
    /// </summary>
    public async Task<List<HolderDistributionHistoryDto>> GetHolderDistributionHistoryAsync(
        int limit = 30, DateTime? from = null, DateTime? to = null, CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        var whereClause = BuildDateRangeWhereClause(from, to);

        cmd.CommandText = $@"
            SELECT
                epoch,
                snapshot_at,
                tick_start,
                tick_end,
                whale_count, large_count, medium_count, small_count, micro_count,
                whale_balance, large_balance, medium_balance, small_balance, micro_balance,
                total_holders, total_balance,
                top10_balance, top50_balance, top100_balance,
                data_source
            FROM holder_distribution_history
            {whereClause}
            ORDER BY snapshot_at DESC
            LIMIT {{lim:UInt32}}";
        AddParam(cmd, "lim", (uint)limit);

        var items = new List<HolderDistributionHistoryDto>();

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var epoch = reader.GetFieldValue<uint>(0);
            var snapshotAt = reader.GetDateTime(1);
            var tickStart = reader.GetFieldValue<ulong>(2);
            var tickEnd = reader.GetFieldValue<ulong>(3);

            var whaleCount = ToUInt64(reader.GetValue(4));
            var largeCount = ToUInt64(reader.GetValue(5));
            var mediumCount = ToUInt64(reader.GetValue(6));
            var smallCount = ToUInt64(reader.GetValue(7));
            var microCount = ToUInt64(reader.GetValue(8));

            // UInt128 columns return BigInteger, use helper method
            var whaleBalance = ToBigDecimal(reader.GetValue(9));
            var largeBalance = ToBigDecimal(reader.GetValue(10));
            var mediumBalance = ToBigDecimal(reader.GetValue(11));
            var smallBalance = ToBigDecimal(reader.GetValue(12));
            var microBalance = ToBigDecimal(reader.GetValue(13));

            var totalHolders = ToUInt64(reader.GetValue(14));
            var totalBalance = ToBigDecimal(reader.GetValue(15));

            var top10 = ToBigDecimal(reader.GetValue(16));
            var top50 = ToBigDecimal(reader.GetValue(17));
            var top100 = ToBigDecimal(reader.GetValue(18));

            var dataSource = reader.GetString(19);

            var brackets = new List<HolderBracketDto>
            {
                new("Whales (≥100B)", whaleCount, whaleBalance,
                    totalBalance > 0 ? whaleBalance / totalBalance * 100 : 0),
                new("Large (20B-100B)", largeCount, largeBalance,
                    totalBalance > 0 ? largeBalance / totalBalance * 100 : 0),
                new("Medium (5B-20B)", mediumCount, mediumBalance,
                    totalBalance > 0 ? mediumBalance / totalBalance * 100 : 0),
                new("Small (500M-5B)", smallCount, smallBalance,
                    totalBalance > 0 ? smallBalance / totalBalance * 100 : 0),
                new("Micro (<500M)", microCount, microBalance,
                    totalBalance > 0 ? microBalance / totalBalance * 100 : 0)
            };

            var concentration = new ConcentrationMetricsDto(
                top10, totalBalance > 0 ? top10 / totalBalance * 100 : 0,
                top50, totalBalance > 0 ? top50 / totalBalance * 100 : 0,
                top100, totalBalance > 0 ? top100 / totalBalance * 100 : 0
            );

            items.Add(new HolderDistributionHistoryDto(
                epoch, snapshotAt, tickStart, tickEnd, brackets, totalHolders, totalBalance, concentration, dataSource
            ));
        }

        items.Reverse();
        return items;
    }

    // =====================================================
    // NETWORK STATS HISTORY
    // =====================================================

    /// <summary>
    /// Get historical network stats
    /// </summary>
    public async Task<List<NetworkStatsHistoryDto>> GetNetworkStatsHistoryAsync(
        int limit = 30, DateTime? from = null, DateTime? to = null, CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        var whereClause = BuildDateRangeWhereClause(from, to);

        cmd.CommandText = $@"
            SELECT
                epoch, snapshot_at, tick_start, tick_end,
                total_transactions, total_transfers, total_volume,
                unique_senders, unique_receivers, total_active_addresses,
                new_addresses, returning_addresses,
                exchange_inflow_volume, exchange_inflow_count,
                exchange_outflow_volume, exchange_outflow_count, exchange_net_flow,
                sc_call_count, sc_unique_callers,
                avg_tx_size, median_tx_size,
                new_users_100m_plus, new_users_1b_plus, new_users_10b_plus
            FROM network_stats_history
            {whereClause}
            ORDER BY snapshot_at DESC
            LIMIT {{lim:UInt32}}";
        AddParam(cmd, "lim", (uint)limit);

        var items = new List<NetworkStatsHistoryDto>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            // UInt128 columns (total_volume, exchange volumes) return BigInteger
            items.Add(new NetworkStatsHistoryDto(
                reader.GetFieldValue<uint>(0),    // epoch
                reader.GetDateTime(1),            // snapshot_at
                ToUInt64(reader.GetValue(2)),   // tick_start
                ToUInt64(reader.GetValue(3)),   // tick_end
                ToUInt64(reader.GetValue(4)),   // total_transactions
                ToUInt64(reader.GetValue(5)),   // total_transfers
                ToBigDecimal(reader.GetValue(6)),       // total_volume (UInt128)
                ToUInt64(reader.GetValue(7)),   // unique_senders
                ToUInt64(reader.GetValue(8)),   // unique_receivers
                ToUInt64(reader.GetValue(9)),   // total_active_addresses
                ToUInt64(reader.GetValue(10)),  // new_addresses
                ToUInt64(reader.GetValue(11)),  // returning_addresses
                ToBigDecimal(reader.GetValue(12)),      // exchange_inflow_volume (UInt128)
                ToUInt64(reader.GetValue(13)),  // exchange_inflow_count
                ToBigDecimal(reader.GetValue(14)),      // exchange_outflow_volume (UInt128)
                ToUInt64(reader.GetValue(15)),  // exchange_outflow_count
                ToBigDecimal(reader.GetValue(16)),      // exchange_net_flow (Int128)
                ToUInt64(reader.GetValue(17)),  // sc_call_count
                ToUInt64(reader.GetValue(18)),  // sc_unique_callers
                ToSafeDouble(reader.GetValue(19)),      // avg_tx_size
                ToSafeDouble(reader.GetValue(20)),      // median_tx_size
                ToUInt64(reader.GetValue(21)),  // new_users_100m_plus
                ToUInt64(reader.GetValue(22)),  // new_users_1b_plus
                ToUInt64(reader.GetValue(23))   // new_users_10b_plus
            ));
        }

        items.Reverse();
        return items;
    }

    /// <summary>
    /// Get extended network stats with current and historical data
    /// </summary>
    public async Task<NetworkStatsExtendedDto> GetNetworkStatsExtendedAsync(
        int historyLimit = 30, DateTime? from = null, DateTime? to = null, CancellationToken ct = default)
    {
        var history = await GetNetworkStatsHistoryAsync(historyLimit, from, to, ct);
        var current = history.Count > 0 ? history[^1] : null;
        return new NetworkStatsExtendedDto(current, history);
    }

    /// <summary>
    /// Get the last network stats snapshot time
    /// </summary>
    public async Task<DateTime?> GetLastNetworkStatsSnapshotTimeAsync(CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = "SELECT max(snapshot_at) FROM network_stats_history";
        var result = await cmd.ExecuteScalarAsync(ct);
        if (result == null || result == DBNull.Value)
            return null;
        return Convert.ToDateTime(result);
    }

    // =====================================================
    // BURN STATS HISTORY
    // =====================================================

    /// <summary>
    /// Get burn stats history with optional date range filter
    /// </summary>
    public async Task<List<BurnStatsHistoryDto>> GetBurnStatsHistoryAsync(
        int limit = 30, DateTime? from = null, DateTime? to = null, CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        var whereClause = BuildDateRangeWhereClause(from, to);

        cmd.CommandText = $@"
            SELECT
                epoch, snapshot_at, tick_start, tick_end,
                total_burned, burn_count, burn_amount,
                dust_burn_count, dust_burned,
                transfer_burn_count, transfer_burned,
                unique_burners, largest_burn, cumulative_burned
            FROM burn_stats_history
            {whereClause}
            ORDER BY snapshot_at DESC
            LIMIT {{lim:UInt32}}";
        AddParam(cmd, "lim", (uint)limit);

        var items = new List<BurnStatsHistoryDto>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            items.Add(new BurnStatsHistoryDto(
                reader.GetFieldValue<uint>(0),          // epoch
                reader.GetDateTime(1),                   // snapshot_at
                ToUInt64(reader.GetValue(2)),    // tick_start
                ToUInt64(reader.GetValue(3)),    // tick_end
                ToUInt64(reader.GetValue(4)),    // total_burned
                ToUInt64(reader.GetValue(5)),    // burn_count
                ToUInt64(reader.GetValue(6)),    // burn_amount
                ToUInt64(reader.GetValue(7)),    // dust_burn_count
                ToUInt64(reader.GetValue(8)),    // dust_burned
                ToUInt64(reader.GetValue(9)),    // transfer_burn_count
                ToUInt64(reader.GetValue(10)),   // transfer_burned
                ToUInt64(reader.GetValue(11)),   // unique_burners
                ToUInt64(reader.GetValue(12)),   // largest_burn
                ToUInt64(reader.GetValue(13))    // cumulative_burned
            ));
        }

        items.Reverse();
        return items;
    }

    /// <summary>
    /// Get extended burn stats with current and historical data
    /// </summary>
    public async Task<List<EpochBurnStatsDto>> GetBurnStatsByEpochAsync(
        int limit = 50, CancellationToken ct = default)
    {
        // Get circulating supply per epoch from spectrum snapshots
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"
            SELECT epoch, total_balance
            FROM spectrum_imports FINAL
            ORDER BY epoch DESC
            LIMIT {lim:UInt32}";
        AddParam(cmd, "lim", (uint)limit);

        const decimal issuancePerEpoch = QubicConstants.IssuanceRate; // 1 trillion

        var items = new List<EpochBurnStatsDto>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var epoch = Convert.ToUInt32(reader.GetValue(0));
            var circulatingSupply = ToDecimal(reader.GetValue(1));
            var totalEmitted = epoch * issuancePerEpoch;
            var totalBurned = totalEmitted - circulatingSupply;

            items.Add(new EpochBurnStatsDto(epoch, circulatingSupply, totalEmitted, totalBurned));
        }

        return items;
    }

    public async Task<BurnStatsExtendedDto> GetBurnStatsExtendedAsync(
        int historyLimit = 30, DateTime? from = null, DateTime? to = null, CancellationToken ct = default)
    {
        var history = await GetBurnStatsHistoryAsync(historyLimit, from, to, ct);
        var current = history.Count > 0 ? history[^1] : null;

        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = "SELECT sum(total_burned) FROM burn_stats_history";
        var allTimeTotal = Convert.ToUInt64(await cmd.ExecuteScalarAsync(ct) ?? 0UL);

        return new BurnStatsExtendedDto(current, history, allTimeTotal);
    }

    /// <summary>
    /// Get the current (latest) epoch from the ticks table (real-time source of truth)
    /// </summary>
    public async Task<uint?> GetCurrentEpochAsync(CancellationToken ct = default)
    {
        // Use ticks table as the real-time source of truth
        // (ticks are indexed continuously, epoch_meta lags behind)
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = "SELECT max(epoch) FROM ticks";
        var result = await cmd.ExecuteScalarAsync(ct);
        if (result != null && result != DBNull.Value)
        {
            var epoch = Convert.ToUInt32(result);
            if (epoch > 0)
                return epoch;
        }

        // Fall back to epoch_meta if ticks table is empty
        await using var metaCmd = _connection.CreateCommand();
        metaCmd.CommandText = "SELECT max(epoch) FROM epoch_meta";
        var metaResult = await metaCmd.ExecuteScalarAsync(ct);
        if (metaResult == null || metaResult == DBNull.Value)
            return null;
        return Convert.ToUInt32(metaResult);
    }

    /// <summary>
    /// Get the tick range (min and max tick_number) for a specific epoch from the ticks table.
    /// </summary>
    public async Task<(ulong MinTick, ulong MaxTick)?> GetTickRangeForEpochAsync(uint epoch, CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"
            SELECT min(tick_number), max(tick_number)
            FROM ticks
            WHERE epoch = {epoch:UInt32}";
        AddParam(cmd, "epoch", epoch);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct) || reader.IsDBNull(0) || reader.IsDBNull(1))
            return null;

        return (ToUInt64(reader.GetValue(0)), ToUInt64(reader.GetValue(1)));
    }

    // =====================================================
    // EPOCH METADATA
    // =====================================================

    /// <summary>
    /// Get epoch metadata by epoch number
    /// </summary>
    public async Task<EpochMetaDto?> GetEpochMetaAsync(uint epoch, CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"
            SELECT epoch, initial_tick, end_tick, end_tick_start_log_id, end_tick_end_log_id,
                   is_complete, updated_at,
                   tick_count, empty_tick_count, tx_count, total_volume, active_addresses, transfer_count, qu_transferred,
                   start_time, end_time, asset_transfer_count, solution_count
            FROM epoch_meta FINAL
            WHERE epoch = {epoch:UInt32}";
        AddParam(cmd, "epoch", epoch);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
            return null;

        return new EpochMetaDto(
            reader.GetFieldValue<uint>(0),
            reader.GetFieldValue<ulong>(1),
            reader.GetFieldValue<ulong>(2),
            reader.GetFieldValue<ulong>(3),
            reader.GetFieldValue<ulong>(4),
            reader.GetFieldValue<byte>(5) == 1,
            reader.GetDateTime(6),
            TickCount: reader.GetFieldValue<ulong>(7),
            EmptyTickCount: reader.GetFieldValue<ulong>(8),
            TxCount: reader.GetFieldValue<ulong>(9),
            TotalVolume: ToBigDecimal(reader.GetValue(10)),
            ActiveAddresses: reader.GetFieldValue<ulong>(11),
            TransferCount: reader.GetFieldValue<ulong>(12),
            QuTransferred: ToBigDecimal(reader.GetValue(13)),
            StartTime: NullableDateTime(reader.GetDateTime(14)),
            EndTime: NullableDateTime(reader.GetDateTime(15)),
            AssetTransferCount: reader.GetFieldValue<ulong>(16),
            SolutionCount: reader.GetFieldValue<ulong>(17)
        );
    }

    // Treat 0 / pre-2020 timestamps as null — they're either DEFAULT 0 or the
    // "1999-11-30" sentinel from old bad-data ticks (see filter in compute step).
    private static DateTime? NullableDateTime(DateTime dt) =>
        dt.Year < 2020 ? (DateTime?)null : dt;

    /// <summary>
    /// Get all epoch metadata, ordered by epoch descending
    /// </summary>
    public async Task<List<EpochMetaDto>> GetAllEpochMetaAsync(int limit = 100, CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            SELECT epoch, initial_tick, end_tick, end_tick_start_log_id, end_tick_end_log_id,
                   is_complete, updated_at,
                   tick_count, empty_tick_count, tx_count, total_volume, active_addresses, transfer_count, qu_transferred,
                   start_time, end_time, asset_transfer_count, solution_count
            FROM epoch_meta FINAL
            ORDER BY epoch DESC
            LIMIT {{lim:UInt32}}";
        AddParam(cmd, "lim", (uint)limit);

        var items = new List<EpochMetaDto>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            items.Add(new EpochMetaDto(
                reader.GetFieldValue<uint>(0),
                reader.GetFieldValue<ulong>(1),
                reader.GetFieldValue<ulong>(2),
                reader.GetFieldValue<ulong>(3),
                reader.GetFieldValue<ulong>(4),
                reader.GetFieldValue<byte>(5) == 1,
                reader.GetDateTime(6),
                TickCount: reader.GetFieldValue<ulong>(7),
                EmptyTickCount: reader.GetFieldValue<ulong>(8),
                TxCount: reader.GetFieldValue<ulong>(9),
                TotalVolume: ToBigDecimal(reader.GetValue(10)),
                ActiveAddresses: reader.GetFieldValue<ulong>(11),
                TransferCount: reader.GetFieldValue<ulong>(12),
                QuTransferred: ToBigDecimal(reader.GetValue(13)),
                StartTime: NullableDateTime(reader.GetDateTime(14)),
                EndTime: NullableDateTime(reader.GetDateTime(15)),
                AssetTransferCount: reader.GetFieldValue<ulong>(16),
                SolutionCount: reader.GetFieldValue<ulong>(17)
            ));
        }

        return items;
    }

    /// <summary>
    /// Upsert epoch metadata
    /// </summary>
    /// <summary>
    /// Update ONLY the tick/log boundaries and completeness of an epoch_meta row,
    /// preserving any stats (tx_count, tick_count, total_volume, …) that
    /// ComputeAndStoreEpochStatsAsync already stored for it.
    ///
    /// epoch_meta is a ReplacingMergeTree keyed on the newest updated_at, so a
    /// boundary-only DTO (whose stats default to 0) passed to UpsertEpochMetaAsync
    /// re-inserts a full row with zeroed stats and WIPES the counts — the cause of
    /// the "tx count unavailable for older epochs" regression, where the
    /// once-per-minute EpochMetaSyncService kept clobbering computed stats.
    /// Read-modify-write (same lesson as the Keycloak partial-PUT bug) avoids it.
    /// </summary>
    public async Task UpsertEpochBoundaryAsync(
        uint epoch, ulong initialTick, ulong endTick,
        ulong endTickStartLogId, ulong endTickEndLogId, bool isComplete,
        CancellationToken ct = default)
    {
        var existing = await GetEpochMetaAsync(epoch, ct);
        var dto = (existing ?? new EpochMetaDto(epoch, 0, 0, 0, 0, false, DateTime.UtcNow)) with
        {
            Epoch = epoch,
            InitialTick = initialTick,
            EndTick = endTick,
            EndTickStartLogId = endTickStartLogId,
            EndTickEndLogId = endTickEndLogId,
            IsComplete = isComplete,
            UpdatedAt = DateTime.UtcNow,
        };
        await UpsertEpochMetaAsync(dto, ct);
    }

    public async Task UpsertEpochMetaAsync(EpochMetaDto epochMeta, CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"
            INSERT INTO epoch_meta
            (epoch, initial_tick, end_tick, end_tick_start_log_id, end_tick_end_log_id, is_complete,
             tick_count, empty_tick_count, tx_count, total_volume, active_addresses, transfer_count, qu_transferred,
             start_time, end_time, asset_transfer_count, solution_count)
            VALUES
            ({epoch:UInt32}, {initialTick:UInt64}, {endTick:UInt64},
             {startLogId:UInt64}, {endLogId:UInt64},
             {isComplete:UInt8},
             {tickCount:UInt64}, {emptyTickCount:UInt64}, {txCount:UInt64}, {totalVolume:Float64},
             {activeAddresses:UInt64}, {transferCount:UInt64}, {quTransferred:Float64},
             {startTime:DateTime64(3)}, {endTime:DateTime64(3)}, {assetTransferCount:UInt64},
             {solutionCount:UInt64})";
        AddParam(cmd, "epoch", epochMeta.Epoch);
        AddParam(cmd, "initialTick", epochMeta.InitialTick);
        AddParam(cmd, "endTick", epochMeta.EndTick);
        AddParam(cmd, "startLogId", epochMeta.EndTickStartLogId);
        AddParam(cmd, "endLogId", epochMeta.EndTickEndLogId);
        AddParam(cmd, "isComplete", (byte)(epochMeta.IsComplete ? 1 : 0));
        AddParam(cmd, "tickCount", epochMeta.TickCount);
        AddParam(cmd, "emptyTickCount", epochMeta.EmptyTickCount);
        AddParam(cmd, "txCount", epochMeta.TxCount);
        AddParam(cmd, "totalVolume", (double)epochMeta.TotalVolume);
        AddParam(cmd, "activeAddresses", epochMeta.ActiveAddresses);
        AddParam(cmd, "transferCount", epochMeta.TransferCount);
        AddParam(cmd, "quTransferred", (double)epochMeta.QuTransferred);
        // Null start/end → ClickHouse default 0 → read-side mapped back to null.
        AddParam(cmd, "startTime", epochMeta.StartTime ?? new DateTime(1970, 1, 1));
        AddParam(cmd, "endTime", epochMeta.EndTime ?? new DateTime(1970, 1, 1));
        AddParam(cmd, "assetTransferCount", epochMeta.AssetTransferCount);
        AddParam(cmd, "solutionCount", epochMeta.SolutionCount);

        await cmd.ExecuteNonQueryAsync(ct);
        _logger.LogInformation("Upserted epoch metadata for epoch {Epoch} (initial_tick={InitialTick}, end_tick={EndTick}, complete={IsComplete})",
            epochMeta.Epoch, epochMeta.InitialTick, epochMeta.EndTick, epochMeta.IsComplete);
    }

    /// <summary>
    /// Get the latest complete epoch from epoch_meta
    /// </summary>
    public async Task<EpochMetaDto?> GetLatestCompleteEpochAsync(CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"
            SELECT epoch, initial_tick, end_tick, end_tick_start_log_id, end_tick_end_log_id,
                   is_complete, updated_at,
                   tick_count, empty_tick_count, tx_count, total_volume, active_addresses, transfer_count, qu_transferred
            FROM epoch_meta FINAL
            WHERE is_complete = 1
            ORDER BY epoch DESC
            LIMIT 1";

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
            return null;

        return new EpochMetaDto(
            reader.GetFieldValue<uint>(0),
            reader.GetFieldValue<ulong>(1),
            reader.GetFieldValue<ulong>(2),
            reader.GetFieldValue<ulong>(3),
            reader.GetFieldValue<ulong>(4),
            reader.GetFieldValue<byte>(5) == 1,
            reader.GetDateTime(6),
            TickCount: reader.GetFieldValue<ulong>(7),
            EmptyTickCount: reader.GetFieldValue<ulong>(8),
            TxCount: reader.GetFieldValue<ulong>(9),
            TotalVolume: ToBigDecimal(reader.GetValue(10)),
            ActiveAddresses: reader.GetFieldValue<ulong>(11),
            TransferCount: reader.GetFieldValue<ulong>(12),
            QuTransferred: ToBigDecimal(reader.GetValue(13))
        );
    }

    /// <summary>
    /// Computes epoch stats from materialized views and stores them in epoch_meta.
    /// Called once when an epoch is marked complete — stats are immutable after that.
    /// </summary>
    public async Task ComputeAndStoreEpochStatsAsync(uint epoch, CancellationToken ct = default)
    {
        // Get existing epoch_meta
        var meta = await GetEpochMetaAsync(epoch, ct);
        if (meta == null)
        {
            _logger.LogWarning("Cannot compute stats for epoch {Epoch}: no epoch_meta found", epoch);
            return;
        }

        // Query all stats from MVs + actual start/end timestamps from the ticks table
        // (filtering bad pre-2020 timestamps that come from corrupt early-indexed rows).
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            SELECT
                COALESCE(ts.tick_count, 0),
                COALESCE(ts.empty_tick_count, 0),
                COALESCE(tx.tx_count, 0),
                COALESCE(tx.total_volume, 0),
                COALESCE(tx.unique_senders, 0) + COALESCE(tx.unique_receivers, 0),
                COALESCE(tr.transfer_count, 0),
                COALESCE(tr.qu_transferred, 0),
                COALESCE(tt.start_time, toDateTime64(0, 3)) AS start_time,
                COALESCE(tt.end_time, toDateTime64(0, 3)) AS end_time,
                COALESCE(asset.asset_count, 0) AS asset_transfer_count,
                COALESCE(sol.solution_count, 0) AS solution_count
            FROM (SELECT 1 as _join) d
            LEFT JOIN (
                -- Direct count from ticks, scoped to the epoch's tick range so
                -- mis-labeled rows from other epochs sitting in this partition
                -- don't inflate the count (see live query for the same fix).
                SELECT
                    uniqExact(tick_number) as tick_count,
                    uniqExactIf(tick_number, is_empty = 1) as empty_tick_count
                FROM ticks
                WHERE epoch = {{epoch:UInt32}}
                  AND tick_number BETWEEN {{minTick:UInt64}} AND {{maxTick:UInt64}}
            ) ts ON 1=1
            LEFT JOIN (
                SELECT
                    sum(tx_count) as tx_count,
                    sum(total_volume) as total_volume,
                    uniqMerge(unique_senders_state) as unique_senders,
                    uniqMerge(unique_receivers_state) as unique_receivers
                FROM epoch_tx_stats FINAL
                WHERE epoch = {{epoch:UInt32}}
            ) tx ON 1=1
            LEFT JOIN (
                SELECT
                    sum(transfer_count) as transfer_count,
                    sum(qu_transferred) as qu_transferred
                FROM epoch_transfer_stats FINAL
                WHERE epoch = {{epoch:UInt32}}
            ) tr ON 1=1
            LEFT JOIN (
                SELECT
                    minIf(timestamp, timestamp > toDateTime('2020-01-01')) AS start_time,
                    maxIf(timestamp, timestamp > toDateTime('2020-01-01')) AS end_time
                FROM ticks
                WHERE epoch = {{epoch:UInt32}}
            ) tt ON 1=1
            LEFT JOIN (
                SELECT sum(count) AS asset_count
                FROM epoch_transfer_by_type FINAL
                WHERE epoch = {{epoch:UInt32}} AND log_type != 0
            ) asset ON 1=1
            LEFT JOIN (
                -- Qubic puzzle-mining solutions: input_type=2 txs targeting the
                -- burn address (all real solutions are burn-directed; excluding
                -- to_address filters out the rare non-mining input_type=2 traffic
                -- like QX/QUTIL contract calls).
                SELECT count() AS solution_count
                FROM transactions
                WHERE epoch = {{epoch:UInt32}}
                  AND input_type = 2
                  AND to_address = {{burn:String}}
            ) sol ON 1=1";
        AddParam(cmd, "epoch", epoch);
        AddParam(cmd, "minTick", meta.InitialTick);
        AddParam(cmd, "maxTick", meta.EndTick > 0 ? meta.EndTick : ulong.MaxValue);
        AddParam(cmd, "burn", AddressLabelService.BurnAddress);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
        {
            _logger.LogWarning("No stats data found for epoch {Epoch}", epoch);
            return;
        }

        var startTime = NullableDateTime(reader.GetDateTime(7));
        var endTime = NullableDateTime(reader.GetDateTime(8));

        var updatedMeta = meta with
        {
            TickCount = ToUInt64(reader.GetValue(0)),
            EmptyTickCount = ToUInt64(reader.GetValue(1)),
            TxCount = ToUInt64(reader.GetValue(2)),
            TotalVolume = ToBigDecimal(reader.GetValue(3)),
            ActiveAddresses = ToUInt64(reader.GetValue(4)),
            TransferCount = ToUInt64(reader.GetValue(5)),
            QuTransferred = ToBigDecimal(reader.GetValue(6)),
            StartTime = startTime,
            EndTime = endTime,
            AssetTransferCount = ToUInt64(reader.GetValue(9)),
            SolutionCount = ToUInt64(reader.GetValue(10)),
            UpdatedAt = DateTime.UtcNow
        };

        await UpsertEpochMetaAsync(updatedMeta, ct);
        _logger.LogInformation(
            "Stored epoch {Epoch} stats: ticks={TickCount}, txs={TxCount}, volume={Volume}, addresses={Addresses}, transfers={Transfers}, solutions={Solutions}, start={Start}, end={End}",
            epoch, updatedMeta.TickCount, updatedMeta.TxCount, updatedMeta.TotalVolume,
            updatedMeta.ActiveAddresses, updatedMeta.TransferCount, updatedMeta.SolutionCount, startTime, endTime);
    }

    // =====================================================
    // EPOCH TRANSITION VALIDATION
    // =====================================================

    /// <summary>
    /// Get the maximum log_id for a given epoch
    /// </summary>
    public async Task<ulong> GetMaxLogIdForEpochAsync(uint epoch, CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = "SELECT max(log_id) FROM logs WHERE epoch = {epoch:UInt32}";
        AddParam(cmd, "epoch", epoch);
        var result = await cmd.ExecuteScalarAsync(ct);
        if (result == null || result == DBNull.Value)
            return 0;
        return Convert.ToUInt64(result);
    }

    /// <summary>
    /// Count logs in a specific log_id range for an epoch
    /// </summary>
    public async Task<ulong> CountLogsInRangeAsync(uint epoch, ulong startLogId, ulong endLogId, CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = "SELECT count() FROM logs WHERE epoch = {epoch:UInt32} AND log_id >= {startLogId:UInt64} AND log_id <= {endLogId:UInt64}";
        AddParam(cmd, "epoch", epoch);
        AddParam(cmd, "startLogId", startLogId);
        AddParam(cmd, "endLogId", endLogId);
        var result = await cmd.ExecuteScalarAsync(ct);
        return result == null || result == DBNull.Value ? 0 : Convert.ToUInt64(result);
    }

    /// <summary>
    /// Check if the END_EPOCH log exists in the specified log range
    /// END_EPOCH log is type 255 (CUSTOM_MESSAGE) with customMessage field matching the OP code
    /// </summary>
    public async Task<bool> HasEndEpochLogAsync(uint epoch, ulong startLogId, ulong endLogId, ulong endEpochOpCode, CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"
            SELECT count() > 0
            FROM logs
            WHERE epoch = {epoch:UInt32}
              AND log_id >= {startLogId:UInt64}
              AND log_id <= {endLogId:UInt64}
              AND log_type = 255
              AND JSONExtractUInt(raw_data, 'customMessage') = {endEpochOpCode:UInt64}";
        AddParam(cmd, "epoch", epoch);
        AddParam(cmd, "startLogId", startLogId);
        AddParam(cmd, "endLogId", endLogId);
        AddParam(cmd, "endEpochOpCode", endEpochOpCode);

        var result = await cmd.ExecuteScalarAsync(ct);
        return result != null && Convert.ToBoolean(result);
    }

    /// <summary>
    /// Insert end epoch logs fetched from Bob
    /// </summary>
    public async Task InsertEndEpochLogsAsync(uint epoch, List<Shared.Models.BobLog> logs, CancellationToken ct = default)
    {
        if (logs.Count == 0)
            return;

        var sb = new StringBuilder();
        sb.AppendLine("INSERT INTO logs (tick_number, epoch, log_id, log_type, tx_hash, source_address, dest_address, amount, asset_name, raw_data, timestamp) VALUES");

        var values = new List<string>();
        foreach (var log in logs)
        {
            var timestamp = DateTime.TryParse(log.Timestamp, out var ts) ? ts : DateTime.UtcNow;
            var rawData = log.GetRawBodyJson() ?? string.Empty;

            values.Add($@"({log.Tick}, {epoch}, {log.LogId}, {log.LogType}, '{EscapeSql(log.TxHash ?? string.Empty)}', '{EscapeSql(log.GetSourceAddress() ?? string.Empty)}', '{EscapeSql(log.GetDestAddress() ?? string.Empty)}', {log.GetAmount()}, '{EscapeSql(log.GetAssetName() ?? string.Empty)}', '{EscapeSql(rawData)}', '{timestamp:yyyy-MM-dd HH:mm:ss.fff}')");
        }

        sb.AppendLine(string.Join(",\n", values));

        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = sb.ToString();
        await cmd.ExecuteNonQueryAsync(ct);

        _logger.LogInformation("Inserted {Count} end epoch logs for epoch {Epoch}", logs.Count, epoch);
    }

    private static string EscapeSql(string value)
    {
        return value.Replace("'", "''");
    }

    private static void AddParam(System.Data.Common.DbCommand cmd, string name, object value)
    {
        cmd.Parameters.Add(new ClickHouse.Client.ADO.Parameters.ClickHouseDbParameter
            { ParameterName = name, Value = value });
    }

    // =====================================================
    // COMPUTOR/MINER FLOW TRACKING METHODS
    // =====================================================

    /// <summary>
    /// Checks if computor list for an epoch has been imported
    /// </summary>
    public async Task<bool> IsComputorListImportedAsync(uint epoch, CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = "SELECT count() FROM computor_imports WHERE epoch = {epoch:UInt32}";
        AddParam(cmd, "epoch", epoch);
        var count = Convert.ToInt64(await cmd.ExecuteScalarAsync(ct));
        return count > 0;
    }

    /// <summary>
    /// Saves computor list for an epoch
    /// </summary>
    public async Task SaveComputorsAsync(uint epoch, List<string> addresses, CancellationToken ct = default)
    {
        if (addresses.Count == 0) return;

        var sb = new StringBuilder();
        sb.AppendLine("INSERT INTO computors (epoch, address, computor_index) VALUES");

        var values = new List<string>();
        for (int i = 0; i < addresses.Count; i++)
        {
            values.Add($"({epoch}, '{EscapeSql(addresses[i])}', {i})");
        }
        sb.AppendLine(string.Join(",\n", values));

        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = sb.ToString();
        await cmd.ExecuteNonQueryAsync(ct);

        await using var importCmd = _connection.CreateCommand();
        importCmd.CommandText = @"INSERT INTO computor_imports (epoch, computor_count) VALUES ({epoch:UInt32}, {cnt:UInt32})";
        AddParam(importCmd, "epoch", epoch);
        AddParam(importCmd, "cnt", (uint)addresses.Count);
        await importCmd.ExecuteNonQueryAsync(ct);

        _logger.LogInformation("Saved {Count} computors for epoch {Epoch}", addresses.Count, epoch);
    }

    /// <summary>
    /// Gets computor list for an epoch
    /// </summary>
    public async Task<ComputorListDto?> GetComputorsAsync(uint epoch, CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"
            SELECT address, computor_index
            FROM computors
            WHERE epoch = {epoch:UInt32}
            ORDER BY computor_index";
        AddParam(cmd, "epoch", epoch);

        var computors = new List<ComputorDto>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var address = reader.GetString(0);
            var label = _labelService.GetLabel(address);
            computors.Add(new ComputorDto(
                Epoch: epoch,
                Address: address,
                Index: reader.GetFieldValue<ushort>(1),
                Label: label
            ));
        }

        if (computors.Count == 0) return null;

        // Get import timestamp
        await using var importCmd = _connection.CreateCommand();
        importCmd.CommandText = "SELECT imported_at FROM computor_imports WHERE epoch = {epoch:UInt32} LIMIT 1";
        AddParam(importCmd, "epoch", epoch);
        var importedAt = await importCmd.ExecuteScalarAsync(ct);

        return new ComputorListDto(
            Epoch: epoch,
            Computors: computors,
            Count: computors.Count,
            ImportedAt: importedAt != null ? Convert.ToDateTime(importedAt) : null
        );
    }

    /// <summary>
    /// Get empty tick statistics per computor for an epoch.
    /// Tick leader = tick_number % 676. Queries only the ticks table (fast, partition-pruned).
    /// </summary>
    public async Task<EpochEmptyTickStatsDto?> GetEmptyTickStatsAsync(uint epoch, CancellationToken ct = default)
    {
        // Get computor list for the epoch (optional — may not exist for current epoch)
        var computorList = await GetComputorsAsync(epoch, ct);
        var computorMap = computorList?.Computors.ToDictionary(c => c.Index)
            ?? new Dictionary<ushort, ComputorDto>();

        // Query empty tick counts and total tick counts per computor index
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"
            SELECT
                toUInt16(tick_number % 676) as computor_index,
                countIf(is_empty = 1) as empty_count,
                count() as total_count
            FROM ticks
            WHERE epoch = {epoch:UInt32}
            GROUP BY computor_index
            ORDER BY computor_index";
        AddParam(cmd, "epoch", epoch);

        var computors = new List<ComputorEmptyTickDto>();
        uint totalEmpty = 0;
        uint totalTicks = 0;

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var idx = reader.GetFieldValue<ushort>(0);
            var emptyCount = Convert.ToUInt32(reader.GetValue(1));
            var tickCount = Convert.ToUInt32(reader.GetValue(2));

            totalEmpty += emptyCount;
            totalTicks += tickCount;

            var address = computorMap.TryGetValue(idx, out var comp) ? comp.Address : "";
            var label = comp?.Label;

            computors.Add(new ComputorEmptyTickDto(idx, address, label, emptyCount, tickCount));
        }

        if (totalTicks == 0) return null;

        return new EpochEmptyTickStatsDto(epoch, totalEmpty, totalTicks, computors);
    }

    /// <summary>
    /// Gets addresses by type from label service
    /// </summary>
    public Task<HashSet<string>> GetAddressesByTypeAsync(string type, CancellationToken ct = default)
    {
        if (!Enum.TryParse<AddressType>(type, ignoreCase: true, out var addressType))
        {
            return Task.FromResult(new HashSet<string>());
        }

        var addresses = _labelService.GetAddressesByType(addressType)
            .Select(a => a.Address)
            .ToHashSet();
        return Task.FromResult(addresses);
    }

    /// <summary>
    /// Gets label for an address
    /// </summary>
    public Task<string?> GetAddressLabelAsync(string address, CancellationToken ct = default)
    {
        var label = _labelService.GetLabel(address);
        return Task.FromResult(label);
    }

    /// <summary>
    /// Gets the input data for a transaction by its hash.
    /// Used for parsing Qutil SendToMany payloads to extract actual destinations.
    /// </summary>
    /// <param name="txHash">The transaction hash</param>
    /// <param name="ct">Cancellation token</param>
    /// <returns>Tuple of (inputType, inputDataHex) or null if not found</returns>
    public async Task<(ushort InputType, string? InputData)?> GetTransactionInputDataAsync(
        string txHash,
        CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            SELECT input_type, input_data
            FROM transactions
            WHERE hash = {{txHash:String}}
            LIMIT 1";
        AddParam(cmd, "txHash", txHash);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (await reader.ReadAsync(ct))
        {
            var inputType = reader.GetFieldValue<ushort>(0);
            var inputData = reader.IsDBNull(1) ? null : reader.GetString(1);
            return (inputType, inputData);
        }

        return null;
    }

    /// <summary>
    /// Gets flow hops for visualization
    /// </summary>
    public async Task<List<FlowHopDto>> GetFlowHopsAsync(
        uint epoch,
        ulong tickStart,
        ulong tickEnd,
        int maxDepth,
        CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            SELECT
                epoch, tick_number, timestamp, tx_hash,
                source_address, dest_address, amount,
                origin_address, origin_type, hop_level, dest_type, dest_label
            FROM flow_hops
            WHERE epoch = {{epoch:UInt32}}
              AND tick_number BETWEEN {{tickStart:UInt64}} AND {{tickEnd:UInt64}}
              AND hop_level <= {{maxDepth:UInt32}}
            ORDER BY hop_level, tick_number";
        AddParam(cmd, "epoch", epoch);
        AddParam(cmd, "tickStart", tickStart);
        AddParam(cmd, "tickEnd", tickEnd);
        AddParam(cmd, "maxDepth", (uint)maxDepth);

        var result = new List<FlowHopDto>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var sourceAddr = reader.GetString(4);
            var destAddr = reader.GetString(5);
            var sourceInfo = _labelService.GetAddressInfo(sourceAddr);
            var destInfo = _labelService.GetAddressInfo(destAddr);
            var destLabel = reader.IsDBNull(11) ? null : reader.GetString(11);
            if (string.IsNullOrEmpty(destLabel))
            {
                destLabel = destInfo?.Label;
            }

            result.Add(new FlowHopDto(
                Epoch: reader.GetFieldValue<uint>(0),
                TickNumber: reader.GetFieldValue<ulong>(1),
                Timestamp: reader.GetDateTime(2),
                TxHash: reader.GetString(3),
                SourceAddress: sourceAddr,
                SourceLabel: sourceInfo?.Label,
                SourceType: sourceInfo?.Type.ToString().ToLowerInvariant(),
                DestAddress: destAddr,
                DestLabel: destLabel,
                DestType: reader.IsDBNull(10) ? null : reader.GetString(10),
                Amount: ToBigDecimal(reader.GetValue(6)),
                OriginAddress: reader.GetString(7),
                OriginType: reader.GetString(8),
                HopLevel: reader.GetFieldValue<byte>(9)
            ));
        }

        return result;
    }

    /// <summary>
    /// Gets all flow hops for a specific emission epoch (across all tick windows).
    /// This is used for visualization to show the complete flow from emission through all tracked hops.
    /// </summary>
    public async Task<List<FlowHopDto>> GetFlowHopsByEmissionEpochAsync(
        uint emissionEpoch,
        int maxDepth,
        CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            SELECT
                epoch, tick_number, timestamp, tx_hash,
                source_address, dest_address, amount,
                origin_address, origin_type, hop_level, dest_type, dest_label
            FROM flow_hops FINAL
            WHERE emission_epoch = {{emissionEpoch:UInt32}}
              AND hop_level <= {{maxDepth:UInt32}}
            ORDER BY hop_level, tick_number";
        AddParam(cmd, "emissionEpoch", emissionEpoch);
        AddParam(cmd, "maxDepth", (uint)maxDepth);

        var result = new List<FlowHopDto>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var sourceAddr = reader.GetString(4);
            var destAddr = reader.GetString(5);
            var sourceInfo = _labelService.GetAddressInfo(sourceAddr);
            var destInfo = _labelService.GetAddressInfo(destAddr);
            var destLabel = reader.IsDBNull(11) ? null : reader.GetString(11);
            if (string.IsNullOrEmpty(destLabel))
            {
                destLabel = destInfo?.Label;
            }

            result.Add(new FlowHopDto(
                Epoch: reader.GetFieldValue<uint>(0),
                TickNumber: reader.GetFieldValue<ulong>(1),
                Timestamp: reader.GetDateTime(2),
                TxHash: reader.GetString(3),
                SourceAddress: sourceAddr,
                SourceLabel: sourceInfo?.Label,
                SourceType: sourceInfo?.Type.ToString().ToLowerInvariant(),
                DestAddress: destAddr,
                DestLabel: destLabel,
                DestType: reader.IsDBNull(10) ? null : reader.GetString(10),
                Amount: ToBigDecimal(reader.GetValue(6)),
                OriginAddress: reader.GetString(7),
                OriginType: reader.GetString(8),
                HopLevel: reader.GetFieldValue<byte>(9)
            ));
        }

        return result;
    }

    /// <summary>
    /// Gets miner flow stats history.
    /// </summary>
    public async Task<List<MinerFlowStatsDto>> GetMinerFlowStatsHistoryAsync(int limit, DateTime? from = null, DateTime? to = null, CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        var whereClause = BuildDateRangeWhereClause(from, to);

        cmd.CommandText = $@"
            SELECT
                epoch, snapshot_at, tick_start, tick_end, emission_epoch,
                total_emission, computor_count, total_outflow, outflow_tx_count,
                flow_to_exchange_direct, flow_to_exchange_1hop, flow_to_exchange_2hop, flow_to_exchange_3plus,
                flow_to_exchange_total, flow_to_exchange_count, flow_to_other, miner_net_position,
                hop_1_volume, hop_2_volume, hop_3_volume, hop_4_plus_volume
            FROM miner_flow_stats
            {whereClause}
            ORDER BY snapshot_at DESC
            LIMIT {{lim:UInt32}}";
        AddParam(cmd, "lim", (uint)limit);

        var result = new List<MinerFlowStatsDto>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            result.Add(new MinerFlowStatsDto(
                Epoch: reader.GetFieldValue<uint>(0),
                SnapshotAt: reader.GetDateTime(1),
                TickStart: reader.GetFieldValue<ulong>(2),
                TickEnd: reader.GetFieldValue<ulong>(3),
                EmissionEpoch: reader.GetFieldValue<uint>(4),
                TotalEmission: ToBigDecimal(reader.GetValue(5)),
                ComputorCount: reader.GetFieldValue<ushort>(6),
                TotalOutflow: ToBigDecimal(reader.GetValue(7)),
                OutflowTxCount: reader.GetFieldValue<ulong>(8),
                FlowToExchangeDirect: ToBigDecimal(reader.GetValue(9)),
                FlowToExchange1Hop: ToBigDecimal(reader.GetValue(10)),
                FlowToExchange2Hop: ToBigDecimal(reader.GetValue(11)),
                FlowToExchange3Plus: ToBigDecimal(reader.GetValue(12)),
                FlowToExchangeTotal: ToBigDecimal(reader.GetValue(13)),
                FlowToExchangeCount: reader.GetFieldValue<ulong>(14),
                FlowToOther: ToBigDecimal(reader.GetValue(15)),
                MinerNetPosition: ToBigDecimal(reader.GetValue(16)),
                Hop1Volume: ToBigDecimal(reader.GetValue(17)),
                Hop2Volume: ToBigDecimal(reader.GetValue(18)),
                Hop3Volume: ToBigDecimal(reader.GetValue(19)),
                Hop4PlusVolume: ToBigDecimal(reader.GetValue(20))
            ));
        }

        return result;
    }

    // =====================================================
    // COMPUTOR EMISSIONS
    // =====================================================

    /// <summary>
    /// Checks if emissions have been imported for an epoch
    /// </summary>
    public async Task<bool> IsEmissionImportedAsync(uint epoch, CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = "SELECT count() FROM emission_imports WHERE epoch = {epoch:UInt32}";
        AddParam(cmd, "epoch", epoch);
        var result = await cmd.ExecuteScalarAsync(ct);
        return Convert.ToInt64(result ?? 0) > 0;
    }

    /// <summary>
    /// Captures and saves emissions for computors at the end of an epoch.
    /// Scans the end-epoch tick logs for transfers from zero address to computor addresses.
    /// </summary>
    public async Task<(int ComputorCount, decimal TotalEmission)> CaptureEmissionsForEpochAsync(
        uint epoch,
        ulong endTick,
        HashSet<string> computorAddresses,
        Dictionary<string, int> addressToIndex,
        CancellationToken ct = default)
    {
        // Query transfers from zero address to computor addresses in the end tick
        var addressList = string.Join(",", computorAddresses.Select(a => $"'{EscapeSql(a)}'"));

        _logger.LogDebug("Computorslist for Epoch {Epoch} in tick {Tick}: {List}", epoch, endTick, addressList);

        await using var queryCmd = _connection.CreateCommand();
        queryCmd.CommandText = $@"
            SELECT
                dest_address,
                sum(amount) as emission_amount,
                max(timestamp) as emission_timestamp
            FROM logs
            WHERE log_type = 0
              AND tick_number = {{endTick:UInt64}}
              AND source_address = {{burnAddr:String}}
              AND dest_address IN ({addressList})
            GROUP BY dest_address";
        AddParam(queryCmd, "endTick", endTick);
        AddParam(queryCmd, "burnAddr", AddressLabelService.BurnAddress);

        var emissions = new List<(string Address, int Index, decimal Amount, DateTime Timestamp)>();
        decimal totalEmission = 0;

        await using var reader = await queryCmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var address = reader.GetString(0);
            var amount = ToBigDecimal(reader.GetValue(1));
            var timestamp = reader.GetDateTime(2);

            if (addressToIndex.TryGetValue(address, out var index))
            {
                emissions.Add((address, index, amount, timestamp));
                totalEmission += amount;
            }
        }

        if (emissions.Count == 0)
        {
            _logger.LogWarning("No emissions found for epoch {Epoch} at tick {Tick}", epoch, endTick);
            return (0, 0);
        }

        // Save emissions
        var sb = new StringBuilder();
        sb.AppendLine(@"INSERT INTO computor_emissions (
            epoch, computor_index, address, emission_amount, emission_tick, emission_timestamp
        ) VALUES");

        var values = emissions.Select(e => $@"(
            {epoch},
            {e.Index},
            '{EscapeSql(e.Address)}',
            {e.Amount},
            {endTick},
            '{e.Timestamp:yyyy-MM-dd HH:mm:ss}'
        )");

        sb.AppendLine(string.Join(",\n", values));

        await using var insertCmd = _connection.CreateCommand();
        insertCmd.CommandText = sb.ToString();
        await insertCmd.ExecuteNonQueryAsync(ct);

        // Save import record
        await using var importCmd = _connection.CreateCommand();
        importCmd.CommandText = @"
            INSERT INTO emission_imports (epoch, computor_count, total_emission, emission_tick)
            VALUES ({epoch:UInt32}, {cnt:UInt32}, {totalEmission:Float64}, {endTick:UInt64})";
        AddParam(importCmd, "epoch", epoch);
        AddParam(importCmd, "cnt", (uint)emissions.Count);
        AddParam(importCmd, "totalEmission", (double)totalEmission);
        AddParam(importCmd, "endTick", endTick);
        await importCmd.ExecuteNonQueryAsync(ct);

        _logger.LogInformation(
            "Captured emissions for epoch {Epoch}: {Count} computors, total {Total}",
            epoch, emissions.Count, totalEmission);

        return (emissions.Count, totalEmission);
    }

    /// <summary>
    /// Gets total emissions for the specified emission epochs from emission_imports table.
    /// Used to calculate accurate total emission tracked across snapshots.
    /// </summary>
    public async Task<decimal> GetTotalEmissionsForEpochsAsync(IEnumerable<uint> epochs, CancellationToken ct = default)
    {
        var epochList = epochs.Distinct().ToList();
        if (epochList.Count == 0) return 0;

        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            SELECT COALESCE(sum(total_emission), 0)
            FROM emission_imports
            WHERE epoch IN ({string.Join(",", epochList)})";

        var result = await cmd.ExecuteScalarAsync(ct);
        return ToBigDecimal(result ?? 0);
    }

    /// <summary>
    /// Gets emission for a specific computor address in an epoch
    /// </summary>
    public async Task<decimal> GetComputorEmissionAsync(uint epoch, string address, CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            SELECT COALESCE(emission_amount, 0)
            FROM computor_emissions
            WHERE epoch = {{epoch:UInt32}} AND address = {{addr:String}}";
        AddParam(cmd, "epoch", epoch);
        AddParam(cmd, "addr", address);

        var result = await cmd.ExecuteScalarAsync(ct);
        return ToBigDecimal(result ?? 0);
    }

    /// <summary>
    /// Gets all emissions for an epoch with computor details
    /// </summary>
    public async Task<List<ComputorEmissionDto>> GetEmissionsForEpochAsync(uint epoch, CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"
            SELECT
                epoch, computor_index, address, emission_amount, emission_tick, emission_timestamp
            FROM computor_emissions
            WHERE epoch = {epoch:UInt32}
            ORDER BY computor_index";
        AddParam(cmd, "epoch", epoch);

        var result = new List<ComputorEmissionDto>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var address = reader.GetString(2);
            var label = _labelService.GetLabel(address);

            result.Add(new ComputorEmissionDto(
                Epoch: reader.GetFieldValue<uint>(0),
                ComputorIndex: reader.GetFieldValue<ushort>(1),
                Address: address,
                Label: label,
                EmissionAmount: ToBigDecimal(reader.GetValue(3)),
                EmissionTick: reader.GetFieldValue<ulong>(4),
                EmissionTimestamp: reader.GetDateTime(5)
            ));
        }

        return result;
    }

    /// <summary>
    /// Gets emission summary for an epoch
    /// </summary>
    public async Task<EmissionSummaryDto?> GetEmissionSummaryAsync(uint epoch, CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"
            SELECT computor_count, total_emission, emission_tick, imported_at
            FROM emission_imports
            WHERE epoch = {epoch:UInt32}";
        AddParam(cmd, "epoch", epoch);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (await reader.ReadAsync(ct))
        {
            return new EmissionSummaryDto(
                Epoch: epoch,
                ComputorCount: reader.GetFieldValue<ushort>(0),
                TotalEmission: ToBigDecimal(reader.GetValue(1)),
                EmissionTick: reader.GetFieldValue<ulong>(2),
                ImportedAt: reader.GetDateTime(3)
            );
        }

        return null;
    }

    // =====================================================
    // CUSTOM FLOW TRACKING
    // =====================================================

    public async Task CreateCustomFlowJobAsync(string jobId, List<string> addresses, List<ulong> balances,
        ulong startTick, string alias, byte maxHops, CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"
            INSERT INTO custom_flow_jobs (
                job_id, alias, start_tick, addresses, balances, max_hops,
                status, last_processed_tick, total_hops_recorded,
                total_terminal_amount, total_pending_amount, error_message
            ) VALUES (
                {jobId:String},
                {alias:String},
                {startTick:UInt64},
                {addresses:Array(String)},
                {balances:Array(UInt64)},
                {maxHops:UInt8},
                'pending',
                0, 0, 0, 0, ''
            )";
        AddParam(cmd, "jobId", jobId);
        AddParam(cmd, "alias", alias);
        AddParam(cmd, "startTick", startTick);
        AddParam(cmd, "addresses", addresses.ToArray());
        AddParam(cmd, "balances", balances.ToArray());
        AddParam(cmd, "maxHops", maxHops);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task<CustomFlowJobDto?> GetCustomFlowJobAsync(string jobId, CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            SELECT job_id, alias, start_tick, addresses, balances, max_hops, status,
                   last_processed_tick, total_hops_recorded, total_terminal_amount, total_pending_amount,
                   error_message, created_at, updated_at
            FROM custom_flow_jobs FINAL
            WHERE job_id = {{jobId:String}}";
        AddParam(cmd, "jobId", jobId);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (await reader.ReadAsync(ct))
        {
            return new CustomFlowJobDto(
                JobId: reader.GetString(0),
                Alias: reader.GetString(1),
                StartTick: reader.GetFieldValue<ulong>(2),
                Addresses: ((string[])reader.GetValue(3)).ToList(),
                Balances: ((ulong[])reader.GetValue(4)).ToList(),
                MaxHops: reader.GetFieldValue<byte>(5),
                Status: reader.GetString(6),
                LastProcessedTick: reader.GetFieldValue<ulong>(7),
                TotalHopsRecorded: reader.GetFieldValue<ulong>(8),
                TotalTerminalAmount: ToBigDecimal(reader.GetValue(9)),
                TotalPendingAmount: ToBigDecimal(reader.GetValue(10)),
                ErrorMessage: reader.GetString(11) is { Length: > 0 } err ? err : null,
                CreatedAt: reader.GetFieldValue<DateTime>(12),
                UpdatedAt: reader.GetFieldValue<DateTime>(13)
            );
        }
        return null;
    }

    public async Task<List<CustomFlowHopDto>> GetCustomFlowHopsAsync(
        string jobId, int maxDepth, CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            SELECT job_id, tick_number, timestamp, tx_hash,
                   source_address, dest_address, amount,
                   origin_address, hop_level, dest_type, dest_label
            FROM custom_flow_hops FINAL
            WHERE job_id = {{jobId:String}}
              AND hop_level <= {{maxDepth:UInt32}}
            ORDER BY hop_level, tick_number";
        AddParam(cmd, "jobId", jobId);
        AddParam(cmd, "maxDepth", (uint)maxDepth);

        var result = new List<CustomFlowHopDto>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var sourceAddr = reader.GetString(4);
            var destAddr = reader.GetString(5);
            result.Add(new CustomFlowHopDto(
                JobId: reader.GetString(0),
                TickNumber: reader.GetFieldValue<ulong>(1),
                Timestamp: reader.GetFieldValue<DateTime>(2),
                TxHash: reader.GetString(3),
                SourceAddress: sourceAddr,
                SourceLabel: _labelService.GetLabel(sourceAddr),
                DestAddress: destAddr,
                DestLabel: reader.GetString(10) is { Length: > 0 } lbl ? lbl : _labelService.GetLabel(destAddr),
                DestType: reader.GetString(9) is { Length: > 0 } dt ? dt : null,
                Amount: Convert.ToDecimal(reader.GetFieldValue<ulong>(6)),
                OriginAddress: reader.GetString(7),
                HopLevel: reader.GetFieldValue<byte>(8)
            ));
        }
        return result;
    }

    public async Task<List<CustomFlowTrackingStateDto>> GetCustomFlowStatesAsync(
        string jobId, CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            SELECT job_id, address, origin_address, address_type,
                   received_amount, sent_amount, pending_amount,
                   hop_level, last_tick, is_terminal, is_complete
            FROM custom_flow_state FINAL
            WHERE job_id = {{jobId:String}}
            ORDER BY hop_level ASC, address";
        AddParam(cmd, "jobId", jobId);

        var result = new List<CustomFlowTrackingStateDto>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            result.Add(new CustomFlowTrackingStateDto(
                JobId: reader.GetString(0),
                Address: reader.GetString(1),
                OriginAddress: reader.GetString(2),
                AddressType: reader.GetString(3),
                ReceivedAmount: ToBigDecimal(reader.GetValue(4)),
                SentAmount: ToBigDecimal(reader.GetValue(5)),
                PendingAmount: ToBigDecimal(reader.GetValue(6)),
                HopLevel: reader.GetFieldValue<byte>(7),
                LastTick: reader.GetFieldValue<ulong>(8),
                IsTerminal: reader.GetFieldValue<byte>(9) == 1,
                IsComplete: reader.GetFieldValue<byte>(10) == 1
            ));
        }
        return result;
    }

    /// <summary>
    /// Get source addresses that sent at least minAmount to exchange addresses in the last N epochs.
    /// depth=1: direct senders to exchanges (deposit addresses).
    /// depth=2: one hop before — the actual user wallets that funded deposit addresses.
    /// Includes clustering to detect addresses that likely belong to the same entity.
    /// </summary>
    public async Task<ExchangeSendersDto> GetExchangeSendersAsync(
        uint epochs = 5, ulong minAmount = 1_000_000_000, int limit = 100, int depth = 1,
        CancellationToken ct = default)
    {
        await _labelService.EnsureFreshDataAsync();
        var exchangeAddresses = _labelService.GetAddressesByType(AddressType.Exchange);

        if (!exchangeAddresses.Any())
            return new ExchangeSendersDto(new List<AddressClusterDto>(), new List<ExchangeSenderDto>(), epochs, minAmount);

        var exchangeAddrSet = exchangeAddresses.Select(e => e.Address).ToHashSet();
        var addressList = string.Join("','", exchangeAddrSet.Select(EscapeSql));

        // Build exclude list for clustering: exchanges + known addresses
        var knownAddresses = _labelService.GetAddressesByType(AddressType.Known);
        var excludeFromClustering = new HashSet<string>(exchangeAddrSet);
        foreach (var k in knownAddresses)
            excludeFromClustering.Add(k.Address);
        var excludeList = string.Join("','", excludeFromClustering.Select(EscapeSql));

        // Get current epoch
        await using var epochCmd = _connection.CreateCommand();
        epochCmd.CommandText = "SELECT max(epoch) FROM ticks";
        var currentEpoch = Convert.ToUInt32(await epochCmd.ExecuteScalarAsync(ct));

        var minEpoch = currentEpoch >= epochs ? currentEpoch - epochs + 1 : 1;

        List<ExchangeSenderDto> senders;
        HashSet<string> senderAddresses;

        if (depth >= 2)
        {
            // Two-hop: find deposit addresses first, then their funders
            (senders, senderAddresses) = await GetExchangeSendersDepth2Async(
                addressList, exchangeAddrSet, minEpoch, currentEpoch, minAmount, limit, ct);
        }
        else
        {
            // Direct senders to exchanges
            (senders, senderAddresses) = await GetExchangeSendersDepth1Async(
                addressList, minEpoch, currentEpoch, minAmount, limit, ct);
        }

        // Query 2: Clustering — only for unknown addresses (exclude exchange/known)
        var clusterLinks = new List<ClusterLinkDto>();
        var clusterCandidates = senderAddresses.Where(a => !excludeFromClustering.Contains(a)).ToHashSet();

        if (clusterCandidates.Count >= 2)
        {
            var candidateList = string.Join("','", clusterCandidates.Select(EscapeSql));

            // Direct transfers between candidate addresses
            await using var directCmd = _connection.CreateCommand();
            directCmd.CommandText = $@"
                SELECT
                    source_address, dest_address, sum(amount) as volume
                FROM logs FINAL
                WHERE log_type = 0
                  AND amount > 0
                  AND source_address IN ('{candidateList}')
                  AND dest_address IN ('{candidateList}')
                  AND epoch >= {{minEpoch:UInt32}}
                GROUP BY source_address, dest_address
                ORDER BY volume DESC";
            AddParam(directCmd, "minEpoch", minEpoch);

            await using var directReader = await directCmd.ExecuteReaderAsync(ct);
            while (await directReader.ReadAsync(ct))
            {
                clusterLinks.Add(new ClusterLinkDto(
                    Address1: directReader.GetString(0),
                    Address2: directReader.GetString(1),
                    Reason: "direct_transfer",
                    Volume: ToDecimal(directReader.GetValue(2))
                ));
            }

            // Common funding sources: addresses that funded multiple candidates
            // Exclude exchange/known addresses as funders too
            await using var funderCmd = _connection.CreateCommand();
            funderCmd.CommandText = $@"
                SELECT
                    source_address as funder,
                    groupArray(dest_address) as funded_addresses,
                    sum(amount) as total_volume
                FROM logs FINAL
                WHERE log_type = 0
                  AND amount > 0
                  AND dest_address IN ('{candidateList}')
                  AND source_address NOT IN ('{excludeList}')
                  AND source_address NOT IN ('{candidateList}')
                  AND epoch >= {{minEpoch:UInt32}}
                GROUP BY source_address
                HAVING length(groupUniqArray(dest_address)) >= 2
                ORDER BY total_volume DESC
                LIMIT 50";
            AddParam(funderCmd, "minEpoch", minEpoch);

            await using var funderReader = await funderCmd.ExecuteReaderAsync(ct);
            while (await funderReader.ReadAsync(ct))
            {
                var funder = funderReader.GetString(0);
                var fundedAddrs = ((string[])funderReader.GetValue(1)).Distinct().Where(a => clusterCandidates.Contains(a)).ToList();
                var volume = ToDecimal(funderReader.GetValue(2));

                for (var i = 0; i < fundedAddrs.Count; i++)
                {
                    for (var j = i + 1; j < fundedAddrs.Count; j++)
                    {
                        var funderLabel = _labelService.GetLabel(funder);
                        var reason = funderLabel != null
                            ? $"common_funder:{funderLabel}"
                            : $"common_funder:{funder[..8]}...{funder[^8..]}";
                        clusterLinks.Add(new ClusterLinkDto(
                            Address1: fundedAddrs[i],
                            Address2: fundedAddrs[j],
                            Reason: reason,
                            Volume: volume
                        ));
                    }
                }
            }
        }

        // Build volume lookup for cluster totals
        var senderVolumes = senders.ToDictionary(s => s.Address, s => s.TotalVolume);

        // Build clusters using union-find
        var clusters = BuildClusters(clusterCandidates, clusterLinks, senderVolumes);

        // Assign cluster IDs to senders
        var addressToCluster = new Dictionary<string, int>();
        foreach (var cluster in clusters)
            foreach (var addr in cluster.Addresses)
                addressToCluster[addr] = cluster.ClusterId;

        senders = senders.Select(s =>
            addressToCluster.TryGetValue(s.Address, out var cid)
                ? s with { ClusterId = cid }
                : s
        ).ToList();

        return new ExchangeSendersDto(clusters, senders, epochs, minAmount);
    }

    private async Task<(List<ExchangeSenderDto> Senders, HashSet<string> Addresses)> GetExchangeSendersDepth1Async(
        string exchangeList, uint minEpoch, uint maxEpoch, ulong minAmount, int limit,
        CancellationToken ct)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            SELECT
                source_address,
                sum(amount) as total_volume,
                count() as tx_count,
                uniq(epoch) as epoch_count
            FROM logs FINAL
            WHERE log_type = 0
              AND amount >= {{minAmt:UInt64}}
              AND dest_address IN ('{exchangeList}')
              AND epoch >= {{minEpoch:UInt32}}
              AND epoch <= {{maxEpoch:UInt32}}
              AND source_address NOT IN ('{exchangeList}')
            GROUP BY source_address
            HAVING total_volume >= {{minAmt:UInt64}}
            ORDER BY total_volume DESC
            LIMIT {{lim:UInt32}}";
        AddParam(cmd, "minAmt", minAmount);
        AddParam(cmd, "minEpoch", minEpoch);
        AddParam(cmd, "maxEpoch", maxEpoch);
        AddParam(cmd, "lim", (uint)limit);

        var senders = new List<ExchangeSenderDto>();
        var addresses = new HashSet<string>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var address = reader.GetString(0);
            addresses.Add(address);
            var label = _labelService.GetLabel(address);
            var info = _labelService.GetAddressInfo(address);
            var type = info?.Type.ToString().ToLowerInvariant();
            var totalVolume = ToDecimal(reader.GetValue(1));

            senders.Add(new ExchangeSenderDto(
                Address: address,
                Label: label,
                Type: type,
                TotalVolume: totalVolume,
                TotalVolumeFormatted: FormatQubicAmount(totalVolume),
                TransactionCount: Convert.ToUInt32(reader.GetValue(2)),
                EpochCount: Convert.ToUInt32(reader.GetValue(3))
            ));
        }
        return (senders, addresses);
    }

    private async Task<(List<ExchangeSenderDto> Senders, HashSet<string> Addresses)> GetExchangeSendersDepth2Async(
        string exchangeList, HashSet<string> exchangeAddrSet, uint minEpoch, uint maxEpoch,
        ulong minAmount, int limit, CancellationToken ct)
    {
        // Step 1: Find deposit addresses (addresses that sent to exchanges)
        await using var depositCmd = _connection.CreateCommand();
        depositCmd.CommandText = $@"
            SELECT DISTINCT source_address
            FROM logs FINAL
            WHERE log_type = 0
              AND amount > 0
              AND dest_address IN ('{exchangeList}')
              AND source_address NOT IN ('{exchangeList}')
              AND epoch >= {{minEpoch:UInt32}}
              AND epoch <= {{maxEpoch:UInt32}}";
        AddParam(depositCmd, "minEpoch", minEpoch);
        AddParam(depositCmd, "maxEpoch", maxEpoch);

        var depositAddresses = new HashSet<string>();
        await using var depositReader = await depositCmd.ExecuteReaderAsync(ct);
        while (await depositReader.ReadAsync(ct))
            depositAddresses.Add(depositReader.GetString(0));

        if (depositAddresses.Count == 0)
            return (new List<ExchangeSenderDto>(), new HashSet<string>());

        var depositList = string.Join("','", depositAddresses.Select(EscapeSql));

        // Step 2: Find addresses that funded those deposit addresses
        // Exclude exchanges and the deposit addresses themselves
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            SELECT
                source_address,
                sum(amount) as total_volume,
                count() as tx_count,
                uniq(epoch) as epoch_count,
                groupUniqArray(dest_address) as via_deposits
            FROM logs FINAL
            WHERE log_type = 0
              AND amount > 0
              AND dest_address IN ('{depositList}')
              AND source_address NOT IN ('{exchangeList}')
              AND source_address NOT IN ('{depositList}')
              AND epoch >= {{minEpoch:UInt32}}
              AND epoch <= {{maxEpoch:UInt32}}
            GROUP BY source_address
            HAVING total_volume >= {{minAmt:UInt64}}
            ORDER BY total_volume DESC
            LIMIT {{lim:UInt32}}";
        AddParam(cmd, "minEpoch", minEpoch);
        AddParam(cmd, "maxEpoch", maxEpoch);
        AddParam(cmd, "minAmt", minAmount);
        AddParam(cmd, "lim", (uint)limit);

        var senders = new List<ExchangeSenderDto>();
        var addresses = new HashSet<string>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var address = reader.GetString(0);
            addresses.Add(address);
            var label = _labelService.GetLabel(address);
            var info = _labelService.GetAddressInfo(address);
            var type = info?.Type.ToString().ToLowerInvariant();
            var totalVolume = ToDecimal(reader.GetValue(1));
            var viaDeposits = ((string[])reader.GetValue(4))
                .Where(d => depositAddresses.Contains(d))
                .ToList();

            senders.Add(new ExchangeSenderDto(
                Address: address,
                Label: label,
                Type: type,
                TotalVolume: totalVolume,
                TotalVolumeFormatted: FormatQubicAmount(totalVolume),
                TransactionCount: Convert.ToUInt32(reader.GetValue(2)),
                EpochCount: Convert.ToUInt32(reader.GetValue(3)),
                ViaDepositAddresses: viaDeposits.Count > 0 ? viaDeposits : null
            ));
        }
        return (senders, addresses);
    }

    private static List<AddressClusterDto> BuildClusters(
        HashSet<string> addresses, List<ClusterLinkDto> links, Dictionary<string, decimal> volumes)
    {
        if (links.Count == 0)
            return new List<AddressClusterDto>();

        // Union-find
        var parent = new Dictionary<string, string>();
        foreach (var addr in addresses)
            parent[addr] = addr;

        string Find(string x)
        {
            while (parent[x] != x)
            {
                parent[x] = parent[parent[x]];
                x = parent[x];
            }
            return x;
        }

        void Union(string a, string b)
        {
            var ra = Find(a);
            var rb = Find(b);
            if (ra != rb) parent[ra] = rb;
        }

        foreach (var link in links)
        {
            if (addresses.Contains(link.Address1) && addresses.Contains(link.Address2))
                Union(link.Address1, link.Address2);
        }

        // Group by root
        var groups = new Dictionary<string, List<string>>();
        foreach (var addr in addresses)
        {
            var root = Find(addr);
            if (!groups.ContainsKey(root))
                groups[root] = new List<string>();
            groups[root].Add(addr);
        }

        // Only return clusters with 2+ members, sorted by total volume desc
        var clusterId = 1;
        var result = new List<AddressClusterDto>();
        foreach (var (_, members) in groups
            .Where(g => g.Value.Count >= 2)
            .OrderByDescending(g => g.Value.Sum(a => volumes.GetValueOrDefault(a, 0))))
        {
            var memberSet = members.ToHashSet();
            var clusterLinks = links
                .Where(l => memberSet.Contains(l.Address1) && memberSet.Contains(l.Address2))
                .ToList();
            var totalVolume = members.Sum(a => volumes.GetValueOrDefault(a, 0));

            result.Add(new AddressClusterDto(clusterId++, members, clusterLinks, totalVolume, FormatQubicAmount(totalVolume)));
        }

        return result;
    }

    // =====================================================
    // TRANSACTION GRAPH
    // =====================================================

    public async Task<TransactionGraphDto> GetAddressGraphAsync(
        string address, int hops = 1, int limit = 20, CancellationToken ct = default)
    {
        var nodes = new Dictionary<string, GraphNodeDto>();
        var links = new List<GraphLinkDto>();
        var addressInfo = _labelService.GetAddressInfo(address);

        // Add center node
        nodes[address] = new GraphNodeDto(
            Address: address,
            Label: addressInfo?.Label,
            Type: addressInfo?.Type.ToString().ToLowerInvariant(),
            TotalVolume: 0,
            Depth: 0
        );

        // Fetch hop-1 counterparties
        var hop1Addresses = await FetchCounterpartiesAsync(address, limit, ct);
        foreach (var (counterparty, amount, txCount) in hop1Addresses)
        {
            var info = _labelService.GetAddressInfo(counterparty);
            nodes.TryAdd(counterparty, new GraphNodeDto(
                Address: counterparty,
                Label: info?.Label,
                Type: info?.Type.ToString().ToLowerInvariant(),
                TotalVolume: amount,
                Depth: 1
            ));
            links.Add(new GraphLinkDto(address, counterparty, amount, txCount));
        }

        // Fetch hop-2 if requested — parallelize all hop-2 queries
        if (hops >= 2)
        {
            var hop1Addrs = hop1Addresses.Select(h => h.address).Take(10).ToList();
            var hop2Tasks = hop1Addrs.Select(async hop1Addr =>
            {
                var hop2 = await FetchCounterpartiesAsync(hop1Addr, 5, ct);
                return (hop1Addr, hop2);
            });
            var hop2Results = await Task.WhenAll(hop2Tasks);

            foreach (var (hop1Addr, hop2) in hop2Results)
            {
                foreach (var (counterparty, amount, txCount) in hop2)
                {
                    if (counterparty == address) continue; // Skip center node
                    var info = _labelService.GetAddressInfo(counterparty);
                    nodes.TryAdd(counterparty, new GraphNodeDto(
                        Address: counterparty,
                        Label: info?.Label,
                        Type: info?.Type.ToString().ToLowerInvariant(),
                        TotalVolume: amount,
                        Depth: 2
                    ));
                    links.Add(new GraphLinkDto(hop1Addr, counterparty, amount, txCount));
                }
            }
        }

        return new TransactionGraphDto(nodes.Values.ToList(), links);
    }

    private async Task<List<(string address, decimal amount, uint txCount)>> FetchCounterpartiesAsync(
        string address, int limit, CancellationToken ct)
    {
        var results = new List<(string, decimal, uint)>();

        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            SELECT counterparty, sum(amount) AS total_amount, count() AS tx_count
            FROM (
                SELECT dest_address AS counterparty, amount
                FROM logs
                PREWHERE source_address = {{address:String}} AND log_type = 0
                WHERE amount > 0
                UNION ALL
                SELECT source_address AS counterparty, amount
                FROM logs
                PREWHERE dest_address = {{address:String}} AND log_type = 0
                WHERE amount > 0
            )
            GROUP BY counterparty
            ORDER BY total_amount DESC
            LIMIT {{limit:UInt32}}";
        AddParam(cmd, "address", address);
        AddParam(cmd, "limit", (uint)limit);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            results.Add((
                reader.GetString(0),
                ToDecimal(reader.GetValue(1)),
                Convert.ToUInt32(reader.GetValue(2))
            ));
        }
        return results;
    }

    // =====================================================
    // ASSET EXPLORER
    // =====================================================

    public async Task<List<AssetSummaryDto>> GetAssetsAsync(CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"
            SELECT
                asset_name,
                issuer_address,
                number_of_decimal_places,
                sumIf(number_of_shares, record_type = 'ownership') AS total_supply,
                countDistinctIf(holder_address, record_type = 'possession' AND number_of_shares > 0) AS holder_count
            FROM asset_snapshots FINAL
            WHERE epoch = (SELECT max(epoch) FROM universe_imports)
              AND record_type IN ('issuance', 'ownership', 'possession')
            GROUP BY asset_name, issuer_address, number_of_decimal_places
            HAVING asset_name != ''
            ORDER BY total_supply DESC";

        var results = new List<AssetSummaryDto>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var issuerAddress = reader.GetString(1);
            var issuerInfo = _labelService.GetAddressInfo(issuerAddress);

            results.Add(new AssetSummaryDto(
                AssetName: reader.GetString(0),
                IssuerAddress: issuerAddress,
                IssuerLabel: issuerInfo?.Label,
                NumberOfDecimalPlaces: Convert.ToInt32(reader.GetValue(2)),
                TotalSupply: Convert.ToInt64(reader.GetValue(3)),
                HolderCount: Convert.ToInt32(reader.GetValue(4))
            ));
        }
        return results;
    }

    public async Task<AssetDetailDto?> GetAssetDetailAsync(string assetName, string? issuer = null, CancellationToken ct = default)
    {
        // Single query: embed epoch subquery + return epoch as extra column
        var issuerFilter = issuer != null ? "AND issuer_address = {issuer:String}" : "";
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            SELECT
                asset_name,
                issuer_address,
                number_of_decimal_places,
                sumIf(number_of_shares, record_type = 'ownership') AS total_supply,
                countDistinctIf(holder_address, record_type = 'possession' AND number_of_shares > 0) AS holder_count,
                (SELECT max(epoch) FROM universe_imports) AS snapshot_epoch
            FROM asset_snapshots FINAL
            WHERE epoch = (SELECT max(epoch) FROM universe_imports)
              AND asset_name = {{name:String}}
              {issuerFilter}
              AND record_type IN ('issuance', 'ownership', 'possession')
            GROUP BY asset_name, issuer_address, number_of_decimal_places
            LIMIT 1";
        AddParam(cmd, "name", assetName);
        if (issuer != null)
            AddParam(cmd, "issuer", issuer);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
            return null;

        var issuerAddress = reader.GetString(1);
        var numberOfDecimalPlaces = Convert.ToInt32(reader.GetValue(2));
        var totalSupply = Convert.ToInt64(reader.GetValue(3));
        var holderCount = Convert.ToInt32(reader.GetValue(4));
        var latestEpoch = Convert.ToUInt32(reader.GetValue(5));

        var issuerInfo = _labelService.GetAddressInfo(issuerAddress);

        // Get top holders (by possession)
        var topHolders = await GetAssetHoldersInternalAsync(latestEpoch, assetName, issuerAddress, 1, 20, ct);

        return new AssetDetailDto(
            AssetName: assetName,
            IssuerAddress: issuerAddress,
            IssuerLabel: issuerInfo?.Label,
            NumberOfDecimalPlaces: numberOfDecimalPlaces,
            TotalSupply: totalSupply,
            HolderCount: holderCount,
            SnapshotEpoch: latestEpoch,
            TopHolders: topHolders.Holders
        );
    }

    public async Task<AssetHoldersPageDto> GetAssetHoldersAsync(
        string assetName, string? issuer, int page, int limit, CancellationToken ct = default)
    {
        // Single query to get epoch + issuer if needed
        await using var metaCmd = _connection.CreateCommand();
        metaCmd.CommandText = $@"
            SELECT
                (SELECT max(epoch) FROM universe_imports) AS latest_epoch,
                (SELECT DISTINCT issuer_address FROM asset_snapshots FINAL
                 WHERE epoch = (SELECT max(epoch) FROM universe_imports)
                   AND asset_name = {{name:String}} AND record_type = 'issuance'
                 LIMIT 1) AS resolved_issuer";
        AddParam(metaCmd, "name", assetName);

        await using var metaReader = await metaCmd.ExecuteReaderAsync(ct);
        if (!await metaReader.ReadAsync(ct) || metaReader.IsDBNull(0))
            return new AssetHoldersPageDto(new List<AssetHolderDetailDto>(), page, limit, 0, 0);

        var latestEpoch = Convert.ToUInt32(metaReader.GetValue(0));
        issuer ??= metaReader.IsDBNull(1) ? "" : metaReader.GetString(1);

        return await GetAssetHoldersInternalAsync(latestEpoch, assetName, issuer, page, limit, ct);
    }

    private async Task<AssetHoldersPageDto> GetAssetHoldersInternalAsync(
        uint epoch, string assetName, string issuerAddress, int page, int limit, CancellationToken ct)
    {
        var offset = (page - 1) * limit;

        // Count total holders
        await using var countCmd = _connection.CreateCommand();
        countCmd.CommandText = $@"
            SELECT count(DISTINCT holder_address)
            FROM asset_snapshots FINAL
            WHERE epoch = {{epoch:UInt32}}
              AND asset_name = {{name:String}}
              AND issuer_address = {{issuer:String}}
              AND record_type = 'possession'
              AND number_of_shares > 0";
        AddParam(countCmd, "epoch", epoch);
        AddParam(countCmd, "name", assetName);
        AddParam(countCmd, "issuer", issuerAddress);
        var totalCount = Convert.ToInt32(await countCmd.ExecuteScalarAsync(ct));

        // Get holders with both ownership and possession shares
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            SELECT
                holder_address,
                sumIf(number_of_shares, record_type = 'ownership') AS owned,
                sumIf(number_of_shares, record_type = 'possession') AS possessed
            FROM asset_snapshots FINAL
            WHERE epoch = {{epoch:UInt32}}
              AND asset_name = {{name:String}}
              AND issuer_address = {{issuer:String}}
              AND record_type IN ('ownership', 'possession')
              AND number_of_shares > 0
            GROUP BY holder_address
            HAVING possessed > 0
            ORDER BY possessed DESC
            LIMIT {{limit:UInt32}} OFFSET {{offset:UInt32}}";
        AddParam(cmd, "epoch", epoch);
        AddParam(cmd, "name", assetName);
        AddParam(cmd, "issuer", issuerAddress);
        AddParam(cmd, "limit", (uint)limit);
        AddParam(cmd, "offset", (uint)offset);

        var holders = new List<AssetHolderDetailDto>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var address = reader.GetString(0);
            var info = _labelService.GetAddressInfo(address);

            holders.Add(new AssetHolderDetailDto(
                Address: address,
                Label: info?.Label,
                Type: info?.Type.ToString().ToLowerInvariant(),
                OwnedShares: Convert.ToInt64(reader.GetValue(1)),
                PossessedShares: Convert.ToInt64(reader.GetValue(2))
            ));
        }

        var totalPages = totalCount > 0 ? (int)Math.Ceiling((double)totalCount / limit) : 0;
        return new AssetHoldersPageDto(holders, page, limit, totalCount, totalPages);
    }

    // =====================================================
    // WHALE ALERTS
    // =====================================================

    public async Task<List<WhaleAlertDto>> GetWhaleAlertsAsync(
        ulong threshold = 10_000_000_000,
        int limit = 50,
        CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            SELECT tick_number, epoch, tx_hash, source_address, dest_address, amount, timestamp
            FROM logs FINAL
            WHERE log_type = 0
              AND amount >= {{threshold:UInt64}}
            ORDER BY tick_number DESC
            LIMIT {{limit:UInt32}}";
        AddParam(cmd, "threshold", threshold);
        AddParam(cmd, "limit", (uint)limit);

        var results = new List<WhaleAlertDto>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var sourceAddress = reader.GetString(3);
            var destAddress = reader.GetString(4);
            var amount = ToDecimal(reader.GetValue(5));
            var sourceInfo = _labelService.GetAddressInfo(sourceAddress);
            var destInfo = _labelService.GetAddressInfo(destAddress);

            results.Add(new WhaleAlertDto(
                TickNumber: ToUInt64(reader.GetValue(0)),
                Epoch: Convert.ToUInt32(reader.GetValue(1)),
                TxHash: reader.GetString(2),
                SourceAddress: sourceAddress,
                SourceLabel: sourceInfo?.Label,
                SourceType: sourceInfo?.Type.ToString().ToLowerInvariant(),
                DestAddress: destAddress,
                DestLabel: destInfo?.Label,
                DestType: destInfo?.Type.ToString().ToLowerInvariant(),
                Amount: amount,
                AmountFormatted: FormatQubicAmount(amount),
                Timestamp: reader.GetDateTime(6)
            ));
        }
        return results;
    }

    // =====================================================
    // CSV EXPORT
    // =====================================================

    public async Task StreamAddressTransfersAsCsvAsync(
        string address,
        uint? epoch,
        StreamWriter writer,
        CancellationToken ct = default)
    {
        await writer.WriteLineAsync("Tick,Epoch,LogType,TxHash,Source,Dest,Amount,AssetName,Timestamp");

        await using var cmd = _connection.CreateCommand();
        var epochFilter = epoch.HasValue ? "AND epoch = {epoch:UInt32}" : "";
        cmd.CommandText = $@"
            SELECT tick_number, epoch, log_type, tx_hash, source_address, dest_address, amount, asset_name, timestamp
            FROM logs FINAL
            WHERE (source_address = {{address:String}} OR dest_address = {{address:String}})
              {epochFilter}
            ORDER BY tick_number DESC
            LIMIT 100000";
        AddParam(cmd, "address", address);
        if (epoch.HasValue)
            AddParam(cmd, "epoch", epoch.Value);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var tick = ToUInt64(reader.GetValue(0));
            var ep = Convert.ToUInt32(reader.GetValue(1));
            var logType = Convert.ToByte(reader.GetValue(2));
            var txHash = reader.GetString(3);
            var source = reader.GetString(4);
            var dest = reader.GetString(5);
            var amount = ToDecimal(reader.GetValue(6));
            var assetName = reader.IsDBNull(7) ? "" : reader.GetString(7);
            var timestamp = reader.GetDateTime(8);

            await writer.WriteLineAsync(
                $"{tick},{ep},{logType},\"{txHash}\",\"{source}\",\"{dest}\",{amount},\"{assetName}\",{timestamp:yyyy-MM-ddTHH:mm:ssZ}");
        }
    }

    private static string FormatQubicAmount(decimal amount)
    {
        if (amount >= 1_000_000_000_000m) return $"{amount / 1_000_000_000_000m:0.##}T QU";
        if (amount >= 1_000_000_000m) return $"{amount / 1_000_000_000m:0.##}B QU";
        if (amount >= 1_000_000m) return $"{amount / 1_000_000m:0.##}M QU";
        if (amount >= 1_000m) return $"{amount / 1_000m:0.##}K QU";
        return $"{amount:0} QU";
    }

    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;
        _connection.Dispose();
    }

    /// <summary>
    /// Helper to convert ClickHouse UInt128 (BigInteger) to decimal
    /// </summary>
    private static decimal ToBigDecimal(object value)
    {
        if (value == null || value == DBNull.Value)
            return 0;

        if (value is BigInteger bigInt)
            return (decimal)bigInt;

        return Convert.ToDecimal(value);
    }

    // =====================================================
    // QEARN STATS
    // =====================================================

    private const string QearnAddress = "JAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAVKHO";

    /// <summary>
    /// Get Qearn stats per epoch.
    /// Completed epochs: read from pre-computed qearn_epoch_stats (no FINAL).
    /// Current epoch: computed live from logs FINAL (cached via API cache TTL).
    /// </summary>
    public async Task<QearnStatsDto> GetQearnStatsAsync(CancellationToken ct = default)
    {
        var epochs = new List<QearnEpochStatsDto>();
        ulong allTimeBurned = 0;
        ulong allTimeInput = 0;
        ulong allTimeOutput = 0;

        // 1. Read persisted completed epochs
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"
            SELECT
                epoch, total_burned, burn_count,
                total_input, input_count,
                total_output, output_count,
                unique_lockers, unique_unlockers
            FROM qearn_epoch_stats
            ORDER BY epoch";

        await using (var reader = await cmd.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                var burned = ToUInt64(reader.GetValue(1));
                var input = ToUInt64(reader.GetValue(3));
                var output = ToUInt64(reader.GetValue(5));
                allTimeBurned += burned;
                allTimeInput += input;
                allTimeOutput += output;

                epochs.Add(new QearnEpochStatsDto(
                    Epoch: reader.GetFieldValue<uint>(0),
                    TotalBurned: burned,
                    BurnCount: ToUInt64(reader.GetValue(2)),
                    TotalInput: input,
                    InputCount: ToUInt64(reader.GetValue(4)),
                    TotalOutput: output,
                    OutputCount: ToUInt64(reader.GetValue(6)),
                    UniqueLockers: ToUInt64(reader.GetValue(7)),
                    UniqueUnlockers: ToUInt64(reader.GetValue(8))
                ));
            }
        }

        // 2. Compute current epoch live from logs
        var currentEpoch = await GetCurrentEpochAsync(ct);
        if (currentEpoch != null)
        {
            await using var liveCmd = _connection.CreateCommand();
            liveCmd.CommandText = @"
                SELECT
                    sumIf(amount, log_type = 8 AND source_address = {qearn:String}) AS total_burned,
                    countIf(log_type = 8 AND source_address = {qearn:String}) AS burn_count,
                    sumIf(amount, log_type = 0 AND dest_address = {qearn:String}) AS total_input,
                    countIf(log_type = 0 AND dest_address = {qearn:String}) AS input_count,
                    sumIf(amount, log_type = 0 AND source_address = {qearn:String}) AS total_output,
                    countIf(log_type = 0 AND source_address = {qearn:String}) AS output_count,
                    uniqIf(source_address, log_type = 0 AND dest_address = {qearn:String}) AS unique_lockers,
                    uniqIf(dest_address, log_type = 0 AND source_address = {qearn:String}) AS unique_unlockers
                FROM logs FINAL
                WHERE epoch = {currentEpoch:UInt32}
                  AND (source_address = {qearn:String} OR dest_address = {qearn:String})
                  AND log_type IN (0, 8)";
            AddParam(liveCmd, "currentEpoch", currentEpoch.Value);
            AddParam(liveCmd, "qearn", QearnAddress);

            await using var liveReader = await liveCmd.ExecuteReaderAsync(ct);
            if (await liveReader.ReadAsync(ct))
            {
                var burned = ToUInt64(liveReader.GetValue(0));
                var input = ToUInt64(liveReader.GetValue(2));
                var output = ToUInt64(liveReader.GetValue(4));

                if (burned > 0 || input > 0 || output > 0)
                {
                    allTimeBurned += burned;
                    allTimeInput += input;
                    allTimeOutput += output;

                    epochs.Add(new QearnEpochStatsDto(
                        Epoch: currentEpoch.Value,
                        TotalBurned: burned,
                        BurnCount: ToUInt64(liveReader.GetValue(1)),
                        TotalInput: input,
                        InputCount: ToUInt64(liveReader.GetValue(3)),
                        TotalOutput: output,
                        OutputCount: ToUInt64(liveReader.GetValue(5)),
                        UniqueLockers: ToUInt64(liveReader.GetValue(6)),
                        UniqueUnlockers: ToUInt64(liveReader.GetValue(7))
                    ));
                }
            }
        }

        return new QearnStatsDto(epochs, allTimeBurned, allTimeInput, allTimeOutput);
    }

    /// <summary>
    /// Backfill Qearn epoch stats for all completed epochs that are missing.
    /// Returns the number of epochs backfilled.
    /// </summary>
    public async Task<(int Backfilled, List<uint> Epochs)> BackfillQearnEpochStatsAsync(CancellationToken ct = default)
    {
        const uint qearnInitialEpoch = 138;

        var currentEpoch = await GetCurrentEpochAsync(ct);
        if (currentEpoch == null || currentEpoch.Value <= qearnInitialEpoch)
            return (0, new List<uint>());

        // Get already-persisted epochs
        await using var existingCmd = _connection.CreateCommand();
        existingCmd.CommandText = "SELECT epoch FROM qearn_epoch_stats";
        var persisted = new HashSet<uint>();
        await using (var existingReader = await existingCmd.ExecuteReaderAsync(ct))
        {
            while (await existingReader.ReadAsync(ct))
                persisted.Add(existingReader.GetFieldValue<uint>(0));
        }

        var backfilled = new List<uint>();

        for (var epoch = qearnInitialEpoch; epoch < currentEpoch.Value && !ct.IsCancellationRequested; epoch++)
        {
            if (persisted.Contains(epoch)) continue;

            await using var queryCmd = _connection.CreateCommand();
            queryCmd.CommandText = @"
                SELECT
                    sumIf(amount, log_type = 8 AND source_address = {qearn:String}) AS total_burned,
                    countIf(log_type = 8 AND source_address = {qearn:String}) AS burn_count,
                    sumIf(amount, log_type = 0 AND dest_address = {qearn:String}) AS total_input,
                    countIf(log_type = 0 AND dest_address = {qearn:String}) AS input_count,
                    sumIf(amount, log_type = 0 AND source_address = {qearn:String}) AS total_output,
                    countIf(log_type = 0 AND source_address = {qearn:String}) AS output_count,
                    uniqIf(source_address, log_type = 0 AND dest_address = {qearn:String}) AS unique_lockers,
                    uniqIf(dest_address, log_type = 0 AND source_address = {qearn:String}) AS unique_unlockers
                FROM logs FINAL
                WHERE epoch = {epoch:UInt32}
                  AND (source_address = {qearn:String} OR dest_address = {qearn:String})
                  AND log_type IN (0, 8)";
            AddParam(queryCmd, "epoch", epoch);
            AddParam(queryCmd, "qearn", QearnAddress);

            await using var reader = await queryCmd.ExecuteReaderAsync(ct);
            if (!await reader.ReadAsync(ct)) continue;

            var totalBurned = ToUInt64(reader.GetValue(0));
            var totalInput = ToUInt64(reader.GetValue(2));
            var totalOutput = ToUInt64(reader.GetValue(4));

            if (totalBurned == 0 && totalInput == 0 && totalOutput == 0) continue;

            await using var insertCmd = _connection.CreateCommand();
            insertCmd.CommandText = @"
                INSERT INTO qearn_epoch_stats
                (epoch, total_burned, burn_count, total_input, input_count,
                 total_output, output_count, unique_lockers, unique_unlockers)
                VALUES
                ({epoch:UInt32}, {totalBurned:UInt64}, {burnCount:UInt64},
                 {totalInput:UInt64}, {inputCount:UInt64},
                 {totalOutput:UInt64}, {outputCount:UInt64},
                 {uniqueLockers:UInt64}, {uniqueUnlockers:UInt64})";
            AddParam(insertCmd, "epoch", epoch);
            AddParam(insertCmd, "totalBurned", totalBurned);
            AddParam(insertCmd, "burnCount", ToUInt64(reader.GetValue(1)));
            AddParam(insertCmd, "totalInput", totalInput);
            AddParam(insertCmd, "inputCount", ToUInt64(reader.GetValue(3)));
            AddParam(insertCmd, "totalOutput", totalOutput);
            AddParam(insertCmd, "outputCount", ToUInt64(reader.GetValue(5)));
            AddParam(insertCmd, "uniqueLockers", ToUInt64(reader.GetValue(6)));
            AddParam(insertCmd, "uniqueUnlockers", ToUInt64(reader.GetValue(7)));

            await insertCmd.ExecuteNonQueryAsync(ct);
            backfilled.Add(epoch);
        }

        return (backfilled.Count, backfilled);
    }

    // =====================================================
    // CCF (Computor Controlled Fund) — READ FROM PERSISTED DATA
    // =====================================================

    /// <summary>
    /// Get all persisted CCF one-time transfers, ordered by tick descending.
    /// </summary>
    public async Task<List<CcfTransferDto>> GetCcfTransfersAsync(CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"
            SELECT tick, epoch, destination, url, amount, success
            FROM ccf_transfers FINAL
            ORDER BY tick DESC";

        var result = new List<CcfTransferDto>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            result.Add(new CcfTransferDto(
                Destination: reader.GetString(2),
                Url: reader.GetString(3),
                Amount: reader.GetFieldValue<long>(4),
                Tick: Convert.ToUInt32(reader.GetValue(0)),
                Epoch: Convert.ToUInt32(reader.GetValue(1)),
                Success: Convert.ToByte(reader.GetValue(5)) != 0
            ));
        }
        return result;
    }

    /// <summary>
    /// Get all persisted CCF regular/subscription payments, ordered by tick descending.
    /// </summary>
    public async Task<List<CcfRegularPaymentDto>> GetCcfRegularPaymentsAsync(CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"
            SELECT tick, epoch, destination, url, amount, period_index, success
            FROM ccf_regular_payments FINAL
            ORDER BY tick DESC";

        var result = new List<CcfRegularPaymentDto>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            result.Add(new CcfRegularPaymentDto(
                Destination: reader.GetString(2),
                Url: reader.GetString(3),
                Amount: reader.GetFieldValue<long>(4),
                Tick: Convert.ToUInt32(reader.GetValue(0)),
                Epoch: Convert.ToUInt32(reader.GetValue(1)),
                PeriodIndex: reader.GetFieldValue<int>(5),
                Success: Convert.ToByte(reader.GetValue(6)) != 0
            ));
        }
        return result;
    }

    /// <summary>
    /// Get CCF spending aggregated per epoch (from persisted transfers + regular payments).
    /// </summary>
    public async Task<List<CcfEpochSpendingDto>> GetCcfSpendingByEpochAsync(CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"
            SELECT epoch, sum(amount) AS total_spent, count() AS transfer_count
            FROM (
                SELECT epoch, amount FROM ccf_transfers FINAL WHERE success = 1
                UNION ALL
                SELECT epoch, amount FROM ccf_regular_payments FINAL WHERE success = 1
            )
            GROUP BY epoch
            ORDER BY epoch";

        var result = new List<CcfEpochSpendingDto>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            result.Add(new CcfEpochSpendingDto(
                Epoch: Convert.ToUInt32(reader.GetValue(0)),
                TotalSpent: Convert.ToInt64(reader.GetValue(1)),
                TransferCount: Convert.ToInt32(reader.GetValue(2))
            ));
        }
        return result;
    }

    /// <summary>
    /// Get CCF total spending (from persisted successful transfers + regular payments).
    /// </summary>
    public async Task<(long totalSpent, int totalCount)> GetCcfTotalSpendingAsync(CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"
            SELECT sum(amount), count()
            FROM (
                SELECT amount FROM ccf_transfers FINAL WHERE success = 1
                UNION ALL
                SELECT amount FROM ccf_regular_payments FINAL WHERE success = 1
            )";

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (await reader.ReadAsync(ct))
        {
            return (
                Convert.ToInt64(reader.GetValue(0)),
                Convert.ToInt32(reader.GetValue(1))
            );
        }
        return (0, 0);
    }

    // =====================================================
    // COMPUTOR REVENUE (read from Analytics-persisted data)
    // =====================================================

    /// <summary>
    /// Read persisted computor revenue for a given epoch from the computor_revenue table.
    /// Data is computed and persisted by the Analytics service's ComputorRevenueService.
    /// </summary>
    public async Task<ComputorRevenueDto?> GetComputorRevenueAsync(uint epoch, CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"
            SELECT epoch, computor_count, issuance_rate,
                   tx_quorum_score, vote_quorum_score, oracle_quorum_score, mining_quorum_score,
                   active_formula, total_computor_revenue, arb_revenue, computors,
                   data_tick, created_at, mining_disabled
            FROM computor_revenue FINAL
            WHERE epoch = {epoch:UInt32}";
        AddParam(cmd, "epoch", epoch);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
            return null;

        // Read all scalar columns + JSON BEFORE the reader is closed; the
        // ownership enrichment opens a second reader on the same connection
        // so the first one must be released first.
        var dtoEpoch       = reader.GetFieldValue<uint>(0);
        var dtoCount       = reader.GetFieldValue<ushort>(1);
        var dtoIssuance    = reader.GetFieldValue<long>(2);
        var dtoTxQuorum    = ToUInt64(reader.GetValue(3));
        var dtoVoteQuorum  = ToUInt64(reader.GetValue(4));
        var dtoOracleQuorum= ToUInt64(reader.GetValue(5));
        var dtoMiningQuorum= ToUInt64(reader.GetValue(6));
        var dtoActiveFormula = Convert.ToInt32(reader.GetValue(7));
        var dtoTotalRevenue= reader.GetFieldValue<long>(8);
        var dtoArbRevenue  = reader.GetFieldValue<long>(9);
        var computorsJson  = reader.GetString(10);
        var dtoDataTick    = ToUInt64(reader.GetValue(11));
        var dtoComputedAt  = reader.GetFieldValue<DateTime>(12);
        var dtoMiningDisabled = reader.GetFieldValue<byte>(13) != 0;
        await reader.CloseAsync();
        // Hard epoch cutover: on and after DogeDisabledFromEpoch the DOGE
        // pipeline is retired regardless of what the persisted row says.
        // Protects against a race where a `computor_revenue` row persisted
        // before this release (mining_disabled=0 by column default) would
        // otherwise keep the view showing stale columns until the next
        // analytics pass rewrites the row.
        if (dtoEpoch >= RevenueV2Calculator.DogeDisabledFromEpoch) dtoMiningDisabled = true;

        var computors = JsonSerializer.Deserialize<ComputorRevenueEntryDto[]>(computorsJson,
            new JsonSerializerOptions { PropertyNameCaseInsensitive = true }) ?? [];

        // Enrich with owner label from computor_ownership (fattydoge snapshot).
        var ownerMap = await GetOwnershipMapAsync(epoch, ct);
        if (ownerMap.Count > 0)
        {
            for (int i = 0; i < computors.Length; i++)
            {
                if (ownerMap.TryGetValue(computors[i].Address, out var owner))
                    computors[i] = computors[i] with { Owner = owner };
            }
        }

        return new ComputorRevenueDto(
            Epoch: dtoEpoch,
            ComputorCount: dtoCount,
            IssuanceRate: dtoIssuance,
            TxQuorumScore: dtoTxQuorum,
            VoteQuorumScore: dtoVoteQuorum,
            OracleQuorumScore: dtoOracleQuorum,
            MiningQuorumScore: dtoMiningQuorum,
            ActiveFormula: dtoActiveFormula,
            TotalComputorRevenue: dtoTotalRevenue,
            ArbRevenue: dtoArbRevenue,
            Computors: computors,
            DataTick: dtoDataTick,
            ComputedAt: dtoComputedAt,
            MiningDisabled: dtoMiningDisabled
        );
    }

    /// <summary>
    /// Identity → owner for the queried epoch.
    /// Ownership labels are sticky — once mapped, they hold across future
    /// epochs until fattydoge explicitly updates them. So we read the most
    /// recent mapping with <c>row_epoch ≤ queried_epoch</c>; an epoch we
    /// never directly snapshotted still gets attribution from prior state.
    /// </summary>
    private async Task<Dictionary<string, string>> GetOwnershipMapAsync(uint epoch, CancellationToken ct)
    {
        var map = new Dictionary<string, string>(676, StringComparer.Ordinal);
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"
            SELECT identity, argMax(owner, epoch) AS owner
            FROM computor_ownership
            WHERE epoch <= {epoch:UInt32}
            GROUP BY identity";
        AddParam(cmd, "epoch", epoch);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            map[reader.GetString(0)] = reader.GetString(1);
        }
        return map;
    }

    /// <summary>
    /// Per-owner aggregation of revenue + DOGE participation for one epoch.
    /// Buckets all 676 computors by their owner label (from fattydoge snapshot
    /// in <c>computor_ownership</c>). Computors without an ownership row are
    /// counted only in the headline totals, not as a synthetic "unknown" owner.
    /// </summary>
    /// <summary>
    /// Epochs for which a persisted owner summary exists. Used by the
    /// frontend selector so users can't pick an epoch with no data.
    /// </summary>
    public async Task<List<uint>> GetOwnerSummaryEpochsAsync(CancellationToken ct = default)
    {
        var epochs = new List<uint>();
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"
            SELECT DISTINCT epoch
            FROM computor_owner_summary
            ORDER BY epoch DESC
            LIMIT 200";
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            epochs.Add(reader.GetFieldValue<uint>(0));
        }
        return epochs;
    }

    private const string UnknownOwnerLabel = "Unknown";

    public async Task<ComputorRevenueByOwnerDto?> GetComputorRevenueByOwnerAsync(uint epoch, CancellationToken ct = default)
    {
        // Prefer the persisted snapshot — single partition read, no in-memory
        // grouping, includes epoch-level totals denormalized onto every row.
        var snapshot = await ReadOwnerSummarySnapshotAsync(epoch, ct);
        if (snapshot != null) return snapshot;

        var full = await GetComputorRevenueAsync(epoch, ct);
        if (full == null) return null;

        // Qubic solutions per address (input_type=2 to_address count).
        var qubicSolutionsByAddress = await LoadQubicSolutionsByAddressAsync(epoch, ct);

        // Network totals — denominators for the participation percentages.
        ulong totalDogePoints = 0;
        ulong totalQubicSolutions = 0;
        foreach (var c in full.Computors)
        {
            totalDogePoints += c.MiningScore;
            if (qubicSolutionsByAddress.TryGetValue(c.Address, out var s))
                totalQubicSolutions += s;
        }

        var withOwner = 0;
        var groups = new Dictionary<string, List<ComputorRevenueEntryDto>>(StringComparer.Ordinal);
        foreach (var c in full.Computors)
        {
            var owner = !string.IsNullOrEmpty(c.Owner) ? c.Owner : UnknownOwnerLabel;
            if (owner != UnknownOwnerLabel) withOwner++;
            if (!groups.TryGetValue(owner, out var list))
            {
                list = new List<ComputorRevenueEntryDto>();
                groups[owner] = list;
            }
            list.Add(c);
        }

        var entries = new List<ComputorOwnerEntryDto>(groups.Count);
        long totalAttributed = 0;
        foreach (var (owner, list) in groups)
        {
            var totalRev = list.Sum(c => c.Revenue);
            totalAttributed += totalRev;

            ulong ownerDoge = 0;
            ulong ownerQubic = 0;
            foreach (var c in list)
            {
                ownerDoge += c.MiningScore;
                if (qubicSolutionsByAddress.TryGetValue(c.Address, out var s))
                    ownerQubic += s;
            }
            var dogePct = totalDogePoints > 0 ? 100.0 * ownerDoge / totalDogePoints : 0.0;
            var qubicPct = totalQubicSolutions > 0 ? 100.0 * ownerQubic / totalQubicSolutions : 0.0;

            entries.Add(new ComputorOwnerEntryDto(
                Owner: owner,
                ComputorCount: list.Count,
                TotalRevenue: totalRev,
                AvgRevenue: list.Count > 0 ? (double)totalRev / list.Count : 0d,
                MaxRevenue: list.Max(c => c.Revenue),
                MinRevenue: list.Min(c => c.Revenue),
                AvgMiningFactor: list.Average(c => (double)c.MiningFactor),
                AvgDogeRootScaled: list.Average(c => (double)c.MultiDimDogeRootScaled),
                ComputorsWithDogeMining: list.Count(c => c.MiningFactor > 0),
                DogePoints: ownerDoge,
                DogeParticipationPercent: dogePct,
                QubicSolutions: ownerQubic,
                QubicSolutionsPercent: qubicPct,
                ComputorIndices: list.Select(c => c.ComputorIndex).OrderBy(i => i).ToArray()));
        }

        return new ComputorRevenueByOwnerDto(
            Epoch: full.Epoch,
            OwnerCount: entries.Count,
            ComputorsWithOwner: withOwner,
            ComputorsWithoutOwner: full.Computors.Length - withOwner,
            TotalAttributedRevenue: totalAttributed,
            TotalDogePoints: totalDogePoints,
            TotalQubicSolutions: totalQubicSolutions,
            Owners: (totalDogePoints > 0
                        ? entries.OrderByDescending(e => e.DogePoints).ThenByDescending(e => e.QubicSolutions).ThenByDescending(e => e.TotalRevenue)
                        : entries.OrderByDescending(e => e.QubicSolutions).ThenByDescending(e => e.TotalRevenue))
                    .ToArray());
    }

    /// <summary>
    /// Per-computor solution-transaction count for the epoch.
    ///
    /// Qubic solution txs are signed by the computor (their public key signs
    /// the tx → <c>from_address</c>) and sent to the burn/zero address. Other
    /// <c>input_type=2</c> traffic — e.g. into smart contracts — isn't a
    /// solution, so we restrict to <c>to_address = BURN</c>.
    /// </summary>
    private async Task<Dictionary<string, ulong>> LoadQubicSolutionsByAddressAsync(uint epoch, CancellationToken ct)
    {
        var map = new Dictionary<string, ulong>(676, StringComparer.Ordinal);
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"
            SELECT from_address, count() AS cnt
            FROM transactions
            WHERE epoch = {epoch:UInt32}
              AND input_type = 2
              AND to_address = {burn:String}
            GROUP BY from_address";
        AddParam(cmd, "epoch", epoch);
        AddParam(cmd, "burn", AddressLabelService.BurnAddress);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            map[reader.GetString(0)] = Convert.ToUInt64(reader.GetValue(1));
        }
        return map;
    }

    /// <summary>
    /// Read a per-epoch owner summary from <c>computor_owner_summary</c>.
    /// Returns null if the epoch hasn't been snapshotted yet — caller should
    /// fall back to the on-the-fly computation path.
    /// </summary>
    private async Task<ComputorRevenueByOwnerDto?> ReadOwnerSummarySnapshotAsync(uint epoch, CancellationToken ct)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"
            SELECT owner, computor_count, total_revenue, avg_revenue,
                   max_revenue, min_revenue, avg_mining_factor, avg_doge_root_scaled,
                   computors_with_doge_mining, doge_points, doge_participation_percent,
                   qubic_solutions, qubic_solutions_percent,
                   computor_indices,
                   total_doge_points, total_qubic_solutions,
                   computors_with_owner, computors_without_owner,
                   total_attributed_revenue
            FROM computor_owner_summary FINAL
            WHERE epoch = {epoch:UInt32}
            ORDER BY doge_points DESC, qubic_solutions DESC, total_revenue DESC";
        AddParam(cmd, "epoch", epoch);

        var owners = new List<ComputorOwnerEntryDto>();
        ulong totalDogePoints = 0;
        ulong totalQubicSolutions = 0;
        int withOwner = 0, withoutOwner = 0;
        long totalAttributed = 0;

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            // Indices are read as a ushort array; ClickHouse client returns it as an array.
            var raw = reader.GetValue(13);
            var indices = raw switch
            {
                ushort[] arr => arr,
                IEnumerable<object> objs => objs.Select(o => Convert.ToUInt16(o)).ToArray(),
                _ => Array.Empty<ushort>()
            };

            owners.Add(new ComputorOwnerEntryDto(
                Owner: reader.GetString(0),
                ComputorCount: (int)reader.GetFieldValue<uint>(1),
                TotalRevenue: reader.GetFieldValue<long>(2),
                AvgRevenue: reader.GetFieldValue<double>(3),
                MaxRevenue: reader.GetFieldValue<long>(4),
                MinRevenue: reader.GetFieldValue<long>(5),
                AvgMiningFactor: reader.GetFieldValue<double>(6),
                AvgDogeRootScaled: reader.GetFieldValue<double>(7),
                ComputorsWithDogeMining: (int)reader.GetFieldValue<uint>(8),
                DogePoints: reader.GetFieldValue<ulong>(9),
                DogeParticipationPercent: reader.GetFieldValue<double>(10),
                QubicSolutions: reader.GetFieldValue<ulong>(11),
                QubicSolutionsPercent: reader.GetFieldValue<double>(12),
                ComputorIndices: indices));

            // Denormalized epoch-level totals — same across every row, just grab once.
            totalDogePoints = reader.GetFieldValue<ulong>(14);
            totalQubicSolutions = reader.GetFieldValue<ulong>(15);
            withOwner = (int)reader.GetFieldValue<uint>(16);
            withoutOwner = (int)reader.GetFieldValue<uint>(17);
            totalAttributed = reader.GetFieldValue<long>(18);
        }

        if (owners.Count == 0) return null;

        return new ComputorRevenueByOwnerDto(
            Epoch: epoch,
            OwnerCount: owners.Count,
            ComputorsWithOwner: withOwner,
            ComputorsWithoutOwner: withoutOwner,
            TotalAttributedRevenue: totalAttributed,
            TotalDogePoints: totalDogePoints,
            TotalQubicSolutions: totalQubicSolutions,
            Owners: owners.ToArray());
    }

    /// <summary>
    /// Drill into one owner: all their computors for the epoch, with revenue
    /// and DOGE-mining indicators. Returns null if the owner has no entries.
    /// </summary>
    public async Task<OwnerDetailDto?> GetOwnerDetailAsync(uint epoch, string owner, CancellationToken ct = default)
    {
        var full = await GetComputorRevenueAsync(epoch, ct);
        if (full == null) return null;

        var qubicSolutionsByAddress = await LoadQubicSolutionsByAddressAsync(epoch, ct);

        // "Unknown" matches every computor whose Owner is null/empty.
        var isUnknown = string.Equals(owner, UnknownOwnerLabel, StringComparison.Ordinal);
        var matching = full.Computors
            .Where(c => isUnknown
                ? string.IsNullOrEmpty(c.Owner)
                : string.Equals(c.Owner, owner, StringComparison.Ordinal))
            .Select(c => new OwnerComputorDto(
                ComputorIndex: c.ComputorIndex,
                Address: c.Address,
                Revenue: c.Revenue,
                MiningFactor: c.MiningFactor,
                MultiDimDogeRootScaled: c.MultiDimDogeRootScaled,
                DogePoints: c.MiningScore,
                QubicSolutions: qubicSolutionsByAddress.TryGetValue(c.Address, out var s) ? s : 0UL))
            .OrderBy(c => c.ComputorIndex)
            .ToArray();

        if (matching.Length == 0) return null;

        var total = matching.Sum(c => c.Revenue);
        return new OwnerDetailDto(
            Epoch: full.Epoch,
            Owner: owner,
            ComputorCount: matching.Length,
            TotalRevenue: total,
            AvgRevenue: (double)total / matching.Length,
            Computors: matching);
    }

    public async Task<List<ulong>> GetEmptyTickListAsync(uint epoch, CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"
            SELECT tick_number FROM ticks
            WHERE epoch = {epoch:UInt32} AND is_empty = 1
            ORDER BY tick_number";
        AddParam(cmd, "epoch", epoch);

        var ticks = new List<ulong>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
            ticks.Add(reader.GetFieldValue<ulong>(0));
        return ticks;
    }

    /// <summary>
    /// Calculate computor revenue on-the-fly with custom tick cutoffs per score category.
    /// Replicates the C++ revenue.h algorithm but allows specifying different tick heights
    /// for TX, vote, and mining score calculations.
    /// </summary>
    public async Task<ComputorRevenueSimulationDto?> SimulateComputorRevenueAsync(
        uint epoch, ulong? txTick, ulong? voteTick, ulong? miningTick, CancellationToken ct = default)
    {
        // Get computor addresses
        var computorList = await GetComputorsAsync(epoch, ct);
        if (computorList == null || computorList.Count != QubicConstants.NumberOfComputors)
            return null;

        var addresses = computorList.Computors.Select(c => c.Address).ToList();

        // Get latest tick for epoch as the "network" tick
        await using var latestCmd = _connection.CreateCommand();
        latestCmd.CommandText = "SELECT max(tick_number) FROM ticks WHERE epoch = {epoch:UInt32}";
        AddParam(latestCmd, "epoch", epoch);
        var latestTickObj = await latestCmd.ExecuteScalarAsync(ct);
        var networkTick = latestTickObj != null && latestTickObj != DBNull.Value
            ? Convert.ToUInt64(latestTickObj) : 0UL;

        // Use provided ticks or fall back to network tick
        var effectiveTxTick = txTick ?? networkTick;
        var effectiveVoteTick = voteTick ?? networkTick;
        var effectiveMiningTick = miningTick ?? networkTick;

        // V1 score sources (legacy multiplicative formula).
        // Mining: V2 epochs (≥ 209) read DOGE (input_type 11); older epochs read the legacy
        // XMR CustomMiningShareCounter (input_type 8). PR #844 removed XMR and DOGE took over.
        var miningInputType = epoch >= RevenueV2Calculator.DefaultV2FromEpoch
            ? RevenueV2Calculator.DogeSharesInputType
            : CoreTransactionInputTypes.CustomMiningShareCounter;

        var txResult = await CalculateTxScoresUpToTickAsync(epoch, effectiveTxTick, ct);
        var voteResult = await CalculatePackedScoresUpToTickAsync(epoch, CoreTransactionInputTypes.VoteCounter, effectiveVoteTick, ct);
        var miningResult = await CalculatePackedScoresUpToTickAsync(epoch, miningInputType, effectiveMiningTick, ct);

        var txScoresV1 = txResult.Scores;
        var voteScores = voteResult.Scores;
        var miningScores = miningResult.Scores;

        // V1 quorum + factors
        var txQuorumV1 = RevenueGetQuorumScore(txScoresV1);
        var voteQuorum = RevenueGetQuorumScore(voteScores);
        var miningQuorumV1 = RevenueGetQuorumScore(miningScores);

        var txFactorsV1 = RevenueComputeFactors(txScoresV1, txQuorumV1);
        var voteFactorsV1 = RevenueComputeFactors(voteScores, voteQuorum);
        var miningFactorsV1 = RevenueComputeFactors(miningScores, miningQuorumV1);

        // V1 revenue
        const ulong scalingThreshold = (ulong)QubicConstants.RevenueScalingThreshold;
        var revenuesV1 = new long[QubicConstants.NumberOfComputors];
        for (int i = 0; i < QubicConstants.NumberOfComputors; i++)
        {
            ulong combined = txFactorsV1[i] * voteFactorsV1[i] * miningFactorsV1[i];
            revenuesV1[i] = (long)(combined * (ulong)QubicConstants.IssuancePerComputor
                / scalingThreshold / scalingThreshold / scalingThreshold);
        }

        // V2: sliding-window TX up to txTick, oracle scores from oracle_computor_summary, DOGE-only mining.
        // gTxRevenuePoints is selected by epoch — legacy 1025-entry / extended 4097-entry (PR #881).
        var (perTickTxCount, initialTick) = await GetPerTickTxCountsForRevenueAsync(epoch, effectiveTxTick, ct);
        var oracleScores = await GetOracleScoresForRevenueAsync(epoch, ct);
        var v2 = RevenueV2Calculator.Compute(
            (long)initialTick, perTickTxCount, oracleScores, miningScores, epoch);

        var slidingTxQuorum = RevenueGetQuorumScore(v2.SlidingWindowTxScoreFull);
        var oracleQuorum = RevenueGetQuorumScore(oracleScores);

        var useV2 = epoch >= RevenueV2Calculator.DefaultV2FromEpoch;

        // Multi-dimension revenue (qubic v1.296.0) — active/paid formula from epoch 218.
        // Honours the txTick cutoff via the observation builder. Same oracle + DOGE inputs as V2.
        var useMultiDim = epoch >= MultiDimRevenueCalculator.DefaultMultiDimFromEpoch;
        MultiDimRevenueCalculator.Result? md = null;
        ulong multiDimTxQuorum = 0;
        if (useMultiDim)
        {
            var dimMap = new RevenueDimensionMap(addresses);
            var obsByTick = await GetPerTickObservationsForRevenueAsync(
                epoch, initialTick, perTickTxCount.Length, effectiveTxTick, dimMap, ct);
            md = MultiDimRevenueCalculator.Compute((long)initialTick, obsByTick, oracleScores, miningScores, epoch);
            multiDimTxQuorum = RevenueGetQuorumScore(md.TxScore);
        }

        int activeFormula = useMultiDim ? 3 : useV2 ? 2 : 1;

        // Build entries (active = multi-dim ≥218, else V2 ≥209, else V1)
        var entries = new ComputorRevenueEntryDto[QubicConstants.NumberOfComputors];
        long totalRevenue = 0;
        long minRevenue = long.MaxValue, maxRevenue = long.MinValue;
        int activeCount = 0;
        for (int i = 0; i < QubicConstants.NumberOfComputors; i++)
        {
            var address = addresses[i];
            long active = useMultiDim ? md!.Revenue[i] : useV2 ? v2.Revenue[i] : revenuesV1[i];
            totalRevenue += active;
            entries[i] = new ComputorRevenueEntryDto(
                ComputorIndex: (ushort)i,
                Address: address,
                Label: _labelService.GetLabel(address),
                TxScore: txScoresV1[i],
                VoteScore: voteScores[i],
                MiningScore: miningScores[i],
                SlidingWindowTxScore: v2.SlidingWindowTxScoreFull[i],
                OracleScore: oracleScores[i],
                TxFactor: useV2 ? v2.TxFactor[i] : txFactorsV1[i],
                VoteFactor: voteFactorsV1[i],
                OracleFactor: v2.OracleFactor[i],
                MiningFactor: useV2 ? v2.MiningFactor[i] : miningFactorsV1[i],
                CombinedMandatoryFactor: v2.CombinedMandatoryFactor[i],
                RevenueV1: revenuesV1[i],
                RevenueV2: v2.Revenue[i],
                RevenueFormula: activeFormula,
                Revenue: active,
                MultiDimTxScore: md?.TxScore[i] ?? 0,
                MultiDimTxFactor: md?.TxFactor[i] ?? 0,
                MultiDimDogeRootScaled: md?.DogeRootScaled[i] ?? 0,
                RevenueMultiDim: md?.Revenue[i] ?? 0
            );
            if (active > 0)
            {
                activeCount++;
                if (active < minRevenue) minRevenue = active;
                if (active > maxRevenue) maxRevenue = active;
            }
        }

        if (activeCount == 0)
        {
            minRevenue = 0;
            maxRevenue = 0;
        }

        var avgRevenue = activeCount > 0 ? totalRevenue / activeCount : 0L;
        var avgPercent = QubicConstants.IssuancePerComputor > 0
            ? (double)avgRevenue / QubicConstants.IssuancePerComputor * 100.0 : 0.0;

        var calcStats = new RevenueCalculationStatsDto(
            TxTicksProcessed: txResult.TicksProcessed,
            VotePacketsProcessed: voteResult.Processed,
            VotePacketsSkippedSize: voteResult.SkippedSize,
            VotePacketsSkippedDuplicate: voteResult.SkippedDuplicate,
            VotePacketsSkippedValidation: voteResult.SkippedValidation,
            VoteFailedExamples: voteResult.FailedExamples,
            MiningPacketsProcessed: miningResult.Processed,
            MiningPacketsSkippedSize: miningResult.SkippedSize,
            MiningPacketsSkippedDuplicate: miningResult.SkippedDuplicate,
            MiningPacketsSkippedValidation: miningResult.SkippedValidation,
            MiningFailedExamples: miningResult.FailedExamples
        );

        return new ComputorRevenueSimulationDto(
            Epoch: epoch,
            ComputorCount: QubicConstants.NumberOfComputors,
            IssuanceRate: QubicConstants.IssuanceRate,
            TickHeights: new RevenueTickHeightsDto(networkTick, effectiveTxTick, effectiveVoteTick, effectiveMiningTick),
            TxQuorumScore: useMultiDim ? multiDimTxQuorum : useV2 ? slidingTxQuorum : txQuorumV1,
            VoteQuorumScore: voteQuorum,
            OracleQuorumScore: oracleQuorum,
            MiningQuorumScore: miningQuorumV1,
            ActiveFormula: activeFormula,
            Overview: new RevenueOverviewDto(minRevenue, maxRevenue, avgRevenue, Math.Round(avgPercent, 2)),
            CalculationStats: calcStats,
            TotalComputorRevenue: totalRevenue,
            ArbRevenue: QubicConstants.IssuanceRate - totalRevenue,
            Computors: entries
        );
    }

    /// <summary>Per-tick TX counts for V2 sliding window. Caps at maxTick so simulations honour the txTick cutoff.</summary>
    private async Task<(ushort[] PerTick, ulong InitialTick)> GetPerTickTxCountsForRevenueAsync(
        uint epoch, ulong maxTick, CancellationToken ct)
    {
        ulong initialTick = 0;
        await using (var metaCmd = _connection.CreateCommand())
        {
            metaCmd.CommandText = "SELECT initial_tick FROM epoch_meta FINAL WHERE epoch = {epoch:UInt32}";
            AddParam(metaCmd, "epoch", epoch);
            var r = await metaCmd.ExecuteScalarAsync(ct);
            if (r != null && r != DBNull.Value)
                initialTick = Convert.ToUInt64(r);
        }

        if (initialTick == 0 || maxTick < initialTick)
            return (Array.Empty<ushort>(), initialTick);

        var totalTicks = (int)(maxTick - initialTick + 1);
        var perTick = new ushort[totalTicks];

        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = "SELECT tick_number, tx_count FROM ticks " +
                          "WHERE epoch = {epoch:UInt32} AND is_empty = 0 AND tx_count > 0 " +
                          "AND tick_number <= {maxTick:UInt64}";
        AddParam(cmd, "epoch", epoch);
        AddParam(cmd, "maxTick", maxTick);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var t = reader.GetFieldValue<ulong>(0);
            var c = reader.GetFieldValue<uint>(1);
            int idx = (int)(t - initialTick);
            if (idx >= 0 && idx < totalTicks)
                perTick[idx] = (ushort)Math.Min(c, ushort.MaxValue);
        }

        return (perTick, initialTick);
    }

    /// <summary>
    /// Sparse per-tick observation vectors for multi-dimension revenue, capped at <paramref name="maxTick"/>
    /// (honours the simulation txTick cutoff). One grouped streaming query; every (from, to) maps to exactly
    /// one dimension. Returns a list indexed by (tick - initialTick) of length <paramref name="totalTicks"/>;
    /// gap/empty ticks get an empty dictionary. No `executed` filter — matches core's inclusion semantics.
    /// </summary>
    private async Task<List<Dictionary<int, ushort>>> GetPerTickObservationsForRevenueAsync(
        uint epoch, ulong initialTick, int totalTicks, ulong maxTick, RevenueDimensionMap dimMap, CancellationToken ct)
    {
        var obs = new List<Dictionary<int, ushort>>(totalTicks);
        for (int i = 0; i < totalTicks; i++) obs.Add(new Dictionary<int, ushort>());
        if (totalTicks <= 0) return obs;

        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = "SELECT tick_number, from_address, to_address, count() AS cnt FROM transactions " +
                          "WHERE epoch = {epoch:UInt32} AND tick_number <= {maxTick:UInt64} " +
                          "GROUP BY tick_number, from_address, to_address ORDER BY tick_number";
        AddParam(cmd, "epoch", epoch);
        AddParam(cmd, "maxTick", maxTick);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var tick = reader.GetFieldValue<ulong>(0);
            int idx = (int)(tick - initialTick);
            if (idx < 0 || idx >= totalTicks) continue;

            var from = reader.GetString(1);
            var to = reader.GetString(2);
            ulong cnt = Convert.ToUInt64(reader.GetValue(3));

            int dim = dimMap.DimFor(from, to);
            var dict = obs[idx];
            ulong cur = dict.TryGetValue(dim, out var prev) ? prev : 0UL;
            dict[dim] = (ushort)Math.Min(cur + cnt, ushort.MaxValue);
        }

        return obs;
    }

    /// <summary>Per-computor oracle scores from the aggregate table. Returns zeros if not yet aggregated.</summary>
    private async Task<ulong[]> GetOracleScoresForRevenueAsync(uint epoch, CancellationToken ct)
    {
        var scores = new ulong[QubicConstants.NumberOfComputors];
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = "SELECT computor_index, estimated_points FROM oracle_computor_summary FINAL " +
                          "WHERE epoch = {epoch:UInt32}";
        AddParam(cmd, "epoch", epoch);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            int idx = reader.GetFieldValue<ushort>(0);
            long pts = Convert.ToInt64(reader.GetValue(1));
            if (idx >= 0 && idx < scores.Length && pts > 0)
                scores[idx] = (ulong)pts;
        }
        return scores;
    }

    private record TxScoreResult(ulong[] Scores, int TicksProcessed);

    private async Task<TxScoreResult> CalculateTxScoresUpToTickAsync(uint epoch, ulong maxTick, CancellationToken ct)
    {
        var scores = new ulong[QubicConstants.NumberOfComputors];
        var maxIdx = QubicProtocolParams.GetMaxTxPerTick(epoch);
        var lut = QubicProtocolParams.GetTxRevenuePoints(epoch);
        int ticksProcessed = 0;
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"
            SELECT tick_number, tx_count FROM ticks
            WHERE epoch = {epoch:UInt32} AND is_empty = 0 AND tx_count > 0
              AND tick_number <= {maxTick:UInt64}";
        AddParam(cmd, "epoch", epoch);
        AddParam(cmd, "maxTick", maxTick);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var tickNumber = reader.GetFieldValue<ulong>(0);
            var txCount = reader.GetFieldValue<uint>(1);
            var computorIdx = (int)(tickNumber % QubicConstants.NumberOfComputors);
            var pointIdx = Math.Min((int)txCount, maxIdx);
            scores[computorIdx] += lut[pointIdx];
            ticksProcessed++;
        }
        return new TxScoreResult(scores, ticksProcessed);
    }

    private record PackedScoreResult(ulong[] Scores, int Processed, int SkippedSize, int SkippedDuplicate, int SkippedValidation, List<FailedPacketDto> FailedExamples);

    private async Task<PackedScoreResult> CalculatePackedScoresUpToTickAsync(
        uint epoch, ushort inputType, ulong maxTick, CancellationToken ct)
    {
        // Build computor address → index lookup for validation
        var computorList = await GetComputorsAsync(epoch, ct);
        var computorIndexByAddress = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
        if (computorList != null)
        {
            foreach (var c in computorList.Computors)
                computorIndexByAddress[c.Address] = c.Index;
        }

        var isVoteCounter = inputType == CoreTransactionInputTypes.VoteCounter;
        var scores = new ulong[QubicConstants.NumberOfComputors];
        var burnAddress = AddressLabelService.BurnAddress;
        var exactHexLen = CoreTransactionInputTypes.PackedComputorInputSize * 2; // 880 * 2 = 1760

        // NO `executed = 1` filter — VoteCounter / DogeMiningShare are protocol
        // txs stored with executed=false (Bob returns Executed=null → indexer
        // stores false). See ComputorRevenueService.CalculatePackedScoresAsync
        // and TickVotePersistenceService for the full rationale.
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            SELECT tick_number, from_address, input_data, hash FROM transactions
            WHERE epoch = {{epoch:UInt32}}
              AND input_type = {{inputType:UInt16}}
              AND to_address = {{burnAddr:String}}
              AND tick_number <= {{maxTick:UInt64}}
            ORDER BY tick_number, hash";
        AddParam(cmd, "epoch", epoch);
        AddParam(cmd, "inputType", inputType);
        AddParam(cmd, "burnAddr", burnAddress);
        AddParam(cmd, "maxTick", maxTick);

        var seenTicks = new HashSet<ulong>();
        int processed = 0, skippedSize = 0, skippedDuplicate = 0, skippedValidation = 0;
        var allFailed = new List<FailedPacketDto>();

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var tickNumber = reader.GetFieldValue<ulong>(0);

            // Only one packet per tick
            if (!seenTicks.Add(tickNumber))
            {
                skippedDuplicate++;
                continue;
            }

            var fromAddress = reader.GetString(1);
            var inputDataHex = reader.GetString(2);
            var txHash = reader.GetString(3);
            if (string.IsNullOrEmpty(inputDataHex)) { skippedSize++; continue; }

            var hex = inputDataHex.StartsWith("0x", StringComparison.OrdinalIgnoreCase)
                ? inputDataHex[2..] : inputDataHex;

            // Require exact size
            if (hex.Length != exactHexLen)
            {
                skippedSize++;
                continue;
            }

            byte[] data;
            try { data = Convert.FromHexString(hex[..(CoreTransactionInputTypes.PackedComputorDataSize * 2)]); }
            catch (FormatException) { skippedSize++; continue; }

            // Determine computor index from sender address
            var computorIdx = computorIndexByAddress.GetValueOrDefault(fromAddress, -1);

            // Validate packet
            var failReason = GetPacketValidationFailure(data, computorIdx, isVoteCounter);
            if (failReason != null)
            {
                skippedValidation++;
                allFailed.Add(new FailedPacketDto(tickNumber, txHash, fromAddress, computorIdx, failReason));
                continue;
            }

            for (int i = 0; i < QubicConstants.NumberOfComputors; i++)
                scores[i] += RevenueExtract10Bit(data, i);

            processed++;
        }
        // Pick up to 20 evenly spaced examples across the failed list
        var failedExamples = EvenlySpacedSample(allFailed, 20);
        return new PackedScoreResult(scores, processed, skippedSize, skippedDuplicate, skippedValidation, failedExamples);
    }

    private static List<T> EvenlySpacedSample<T>(List<T> source, int maxCount)
    {
        if (source.Count <= maxCount) return source;
        var result = new List<T>(maxCount);
        for (int i = 0; i < maxCount; i++)
        {
            var idx = (int)((long)i * (source.Count - 1) / (maxCount - 1));
            result.Add(source[idx]);
        }
        return result;
    }

    /// <summary>
    /// Validate a vote/mining packet. Returns null if valid, or a reason string if invalid.
    /// </summary>
    private static string? GetPacketValidationFailure(byte[] data, int computorIdx, bool isVoteCounter)
    {
        if (isVoteCounter)
        {
            ulong sum = 0;
            var values = new uint[QubicConstants.NumberOfComputors];
            for (int i = 0; i < QubicConstants.NumberOfComputors; i++)
            {
                values[i] = RevenueExtract10Bit(data, i);
                sum += values[i];
            }

            var minSum = (ulong)(QubicConstants.NumberOfComputors - 1) * (ulong)QubicConstants.Quorum;
            if (sum < minSum)
                return $"sum={sum} < required={minSum}";

            if (computorIdx >= 0 && computorIdx < QubicConstants.NumberOfComputors && values[computorIdx] != 0)
                return $"self-vote={values[computorIdx]} (computor {computorIdx})";
        }
        else
        {
            if (computorIdx >= 0 && computorIdx < QubicConstants.NumberOfComputors)
            {
                var ownValue = RevenueExtract10Bit(data, computorIdx);
                if (ownValue != 0)
                    return $"self-score={ownValue} (computor {computorIdx})";
            }
        }

        return null;
    }

    // RevenueExtract10Bit → PackedComputorData.Extract10Bit (shared).
    // Wrapper kept for existing call sites inside RecomputeRevenue path.
    private static uint RevenueExtract10Bit(byte[] data, int idx) =>
        QubicExplorer.Shared.Services.PackedComputorData.Extract10Bit(data, idx);

    private static ulong RevenueGetQuorumScore(ulong[] scores)
    {
        var sorted = new ulong[QubicConstants.Quorum + 1];
        for (int i = 0; i < QubicConstants.NumberOfComputors; i++)
        {
            sorted[QubicConstants.Quorum] = scores[i];
            int j = QubicConstants.Quorum;
            while (j > 0 && sorted[j - 1] < sorted[j])
            {
                (sorted[j - 1], sorted[j]) = (sorted[j], sorted[j - 1]);
                j--;
            }
        }
        return sorted[QubicConstants.Quorum - 1] == 0 ? 1 : sorted[QubicConstants.Quorum - 1];
    }

    private static ulong[] RevenueComputeFactors(ulong[] scores, ulong quorumScore)
    {
        const ulong threshold = (ulong)QubicConstants.RevenueScalingThreshold;
        var factors = new ulong[QubicConstants.NumberOfComputors];
        for (int i = 0; i < QubicConstants.NumberOfComputors; i++)
        {
            if (scores[i] == 0)
                factors[i] = 0;
            else if (scores[i] >= quorumScore)
                factors[i] = threshold;
            else
                factors[i] = threshold * scores[i] / quorumScore;
        }
        return factors;
    }

    /// <summary>
    /// Helper to safely convert to double, handling NaN/Infinity from empty aggregates
    /// </summary>
    private static double ToSafeDouble(object value)
    {
        if (value == null || value == DBNull.Value)
            return 0;

        var d = Convert.ToDouble(value);
        return double.IsNaN(d) || double.IsInfinity(d) ? 0 : d;
    }

    /// <summary>
    /// Get address ledger: opening balance from spectrum snapshot + all QU transfers in the epoch,
    /// building a running balance like an accounting ledger.
    /// </summary>
    public async Task<AddressLedgerDto> GetAddressLedgerAsync(
        string address, uint epoch, CancellationToken ct = default)
    {
        // 1. Get opening balance from balance_snapshots.
        //    Spectrum convention: snapshot[epoch=N] is the authoritative ledger
        //    at the START of epoch N (= end of epoch N-1). So we want the latest
        //    snapshot for this address whose epoch is at-or-before N. Using
        //    `epoch <= N` (instead of `= N`) gracefully handles the case where
        //    the spectrum import for this exact epoch didn't include this
        //    address (the file only contains non-zero accounts).
        long openingBalance = 0;
        uint anchorLedgerEpoch = 0;
        await using (var balCmd = _connection.CreateCommand())
        {
            balCmd.CommandText = @"
                SELECT epoch, balance
                FROM balance_snapshots
                WHERE address = {address:String}
                  AND epoch <= {epoch:UInt32}
                ORDER BY epoch DESC
                LIMIT 1";
            AddParam(balCmd, "address", address);
            AddParam(balCmd, "epoch", epoch);

            await using var r = await balCmd.ExecuteReaderAsync(ct);
            if (await r.ReadAsync(ct))
            {
                anchorLedgerEpoch = r.GetFieldValue<uint>(0);
                openingBalance = Convert.ToInt64(r.GetValue(1));
            }
        }

        // If the anchor snapshot is from an earlier epoch (no snapshot for the
        // exact epoch), top up with all QU transfers in the intermediate epochs
        // [anchorLedgerEpoch, epoch-1] so the running balance starts correctly.
        if (anchorLedgerEpoch > 0 && anchorLedgerEpoch < epoch)
        {
            await using var gapCmd = _connection.CreateCommand();
            gapCmd.CommandText = @"
                SELECT
                    sumIf(amount, dest_address = {address:String}) -
                    sumIf(amount, source_address = {address:String}) AS net
                FROM logs
                WHERE log_type = 0
                  AND epoch >= {anchor:UInt32}
                  AND epoch < {epoch:UInt32}
                  AND (source_address = {address:String} OR dest_address = {address:String})";
            AddParam(gapCmd, "address", address);
            AddParam(gapCmd, "anchor", anchorLedgerEpoch);
            AddParam(gapCmd, "epoch", epoch);
            var r = await gapCmd.ExecuteScalarAsync(ct);
            if (r != null && r != DBNull.Value)
                openingBalance += Convert.ToInt64(r);
        }

        // 2. Get all QU transfers (log_type = 0) involving this address in this epoch,
        //    ordered by tick and log_id
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"
            SELECT tick_number, timestamp, tx_hash, log_type, source_address, dest_address, amount
            FROM logs
            WHERE epoch = {epoch:UInt32}
              AND log_type = 0
              AND (source_address = {address:String} OR dest_address = {address:String})
            ORDER BY tick_number ASC, log_id ASC
            LIMIT 10000";
        AddParam(cmd, "epoch", epoch);
        AddParam(cmd, "address", address);

        var entries = new List<LedgerEntryDto>();
        long runningBalance = openingBalance;

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var tickNumber = Convert.ToUInt64(reader["tick_number"]);
            var timestamp = Convert.ToDateTime(reader["timestamp"]);
            var txHash = reader["tx_hash"]?.ToString();
            var logType = Convert.ToByte(reader["log_type"]);
            var sourceAddress = reader["source_address"]?.ToString() ?? "";
            var destAddress = reader["dest_address"]?.ToString() ?? "";
            var amount = Convert.ToInt64(reader["amount"]);

            string direction;
            string? counterparty;

            if (destAddress == address)
            {
                direction = "in";
                counterparty = sourceAddress;
                runningBalance += amount;
            }
            else
            {
                direction = "out";
                counterparty = destAddress;
                runningBalance -= amount;
            }

            entries.Add(new LedgerEntryDto(
                tickNumber,
                timestamp,
                txHash,
                logType,
                LogTypes.GetName(logType),
                counterparty,
                direction,
                amount,
                runningBalance
            ));
        }

        return new AddressLedgerDto(
            address,
            epoch,
            openingBalance,
            runningBalance,
            entries
        );
    }

    /// <summary>
    /// Per-phase per-contract summary of execution fee reports.
    /// AgreedFee replicates the network's 2/3 ascending percentile aggregation.
    /// </summary>
    public async Task<List<ExecutionFeePhaseSummaryDto>> GetExecutionFeeSummaryAsync(
        uint epoch, CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            WITH agg AS (
                SELECT
                    phase_number,
                    any(phase_tick) AS phase_tick,
                    contract_index,
                    min(reported_fee) AS min_fee,
                    max(reported_fee) AS max_fee,
                    avg(reported_fee) AS avg_fee,
                    median(reported_fee) AS median_fee,
                    arrayElement(arraySort(groupArray(reported_fee)), toInt64(round(count() * 2 / 3))) AS agreed_fee,
                    count() AS report_count
                FROM execution_fee_reports FINAL
                WHERE epoch = {{epoch:UInt32}}
                GROUP BY phase_number, contract_index
            )
            SELECT
                a.phase_number, a.phase_tick, t.timestamp,
                a.contract_index, a.min_fee, a.max_fee, a.avg_fee, a.median_fee, a.agreed_fee, a.report_count
            FROM agg a
            LEFT JOIN (SELECT tick_number, any(timestamp) AS timestamp FROM ticks WHERE epoch = {{epoch:UInt32}} GROUP BY tick_number) AS t
              ON t.tick_number = a.phase_tick
            ORDER BY a.phase_number ASC, a.contract_index ASC";
        AddParam(cmd, "epoch", epoch);

        var items = new List<ExecutionFeePhaseSummaryDto>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            DateTime? ts = reader.IsDBNull(2) ? null : reader.GetDateTime(2);
            // Filter out epoch placeholder timestamps from the fix earlier
            if (ts.HasValue && ts.Value.Year < 2020) ts = null;

            items.Add(new ExecutionFeePhaseSummaryDto(
                reader.GetFieldValue<uint>(0),
                reader.GetFieldValue<ulong>(1),
                ts,
                reader.GetFieldValue<ushort>(3),
                ToUInt64(reader.GetValue(4)),
                ToUInt64(reader.GetValue(5)),
                (ulong)Convert.ToDouble(reader.GetValue(6)),
                (ulong)Convert.ToDouble(reader.GetValue(7)),
                ToUInt64(reader.GetValue(8)),
                Convert.ToInt32(reader.GetValue(9))
            ));
        }
        return items;
    }

    /// <summary>
    /// Vote progression for a single contract across all phases of an epoch.
    /// Returns every reported fee per phase + the agreed value.
    /// </summary>
    public async Task<ExecutionFeeContractResponseDto> GetExecutionFeeContractAsync(
        uint epoch, ushort contractIndex, CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            SELECT phase_number, phase_tick, computor_index, reported_fee
            FROM execution_fee_reports FINAL
            WHERE epoch = {{epoch:UInt32}}
              AND contract_index = {{contractIdx:UInt16}}
            ORDER BY phase_number ASC, computor_index ASC";
        AddParam(cmd, "epoch", epoch);
        AddParam(cmd, "contractIdx", contractIndex);

        var byPhase = new SortedDictionary<uint, (ulong PhaseTick, List<ExecutionFeeContractEntryDto> Reports)>();
        await using (var reader = await cmd.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                var phase = reader.GetFieldValue<uint>(0);
                var phaseTick = reader.GetFieldValue<ulong>(1);
                var compIdx = reader.GetFieldValue<ushort>(2);
                var fee = reader.GetFieldValue<ulong>(3);

                if (!byPhase.TryGetValue(phase, out var bucket))
                {
                    bucket = (phaseTick, new List<ExecutionFeeContractEntryDto>());
                    byPhase[phase] = bucket;
                }
                bucket.Reports.Add(new ExecutionFeeContractEntryDto(compIdx, fee));
            }
        }

        // Lookup tick → timestamp for all phase ticks in this contract's history
        var phaseTicks = byPhase.Values.Select(v => v.PhaseTick).Distinct().ToList();
        var tickTimestamps = await GetTickTimestampsAsync(epoch, phaseTicks, ct);

        var phases = new List<ExecutionFeeContractPhaseDto>(byPhase.Count);
        foreach (var (phase, bucket) in byPhase)
        {
            var sorted = bucket.Reports.Select(r => r.ReportedFee).OrderBy(f => f).ToList();
            ulong agreed = 0;
            if (sorted.Count > 0)
            {
                var idx = (int)Math.Round(sorted.Count * 2.0 / 3.0);
                if (idx >= sorted.Count) idx = sorted.Count - 1;
                agreed = sorted[idx];
            }
            tickTimestamps.TryGetValue(bucket.PhaseTick, out var ts);
            phases.Add(new ExecutionFeeContractPhaseDto(phase, bucket.PhaseTick, ts, agreed, bucket.Reports));
        }

        return new ExecutionFeeContractResponseDto(epoch, contractIndex, phases);
    }

    private async Task<Dictionary<ulong, DateTime?>> GetTickTimestampsAsync(
        uint epoch, List<ulong> ticks, CancellationToken ct)
    {
        var map = new Dictionary<ulong, DateTime?>();
        if (ticks.Count == 0) return map;

        var inList = string.Join(",", ticks);
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            SELECT tick_number, any(timestamp) FROM ticks
            WHERE epoch = {{epoch:UInt32}} AND tick_number IN ({inList})
            GROUP BY tick_number";
        AddParam(cmd, "epoch", epoch);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var tick = reader.GetFieldValue<ulong>(0);
            DateTime? ts = reader.IsDBNull(1) ? null : reader.GetDateTime(1);
            if (ts.HasValue && ts.Value.Year < 2020) ts = null;
            map[tick] = ts;
        }
        return map;
    }

    /// <summary>
    /// All contracts' summaries for a single phase.
    /// </summary>
    public async Task<ExecutionFeePhaseDetailDto> GetExecutionFeePhaseAsync(
        uint epoch, uint phaseNumber, CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            SELECT
                any(phase_tick) AS phase_tick,
                contract_index,
                min(reported_fee) AS min_fee,
                max(reported_fee) AS max_fee,
                avg(reported_fee) AS avg_fee,
                median(reported_fee) AS median_fee,
                arrayElement(arraySort(groupArray(reported_fee)), toInt64(round(count() * 2 / 3))) AS agreed_fee,
                count() AS report_count
            FROM execution_fee_reports FINAL
            WHERE epoch = {{epoch:UInt32}}
              AND phase_number = {{phase:UInt32}}
            GROUP BY contract_index
            ORDER BY agreed_fee DESC";
        AddParam(cmd, "epoch", epoch);
        AddParam(cmd, "phase", phaseNumber);

        ulong phaseTick = 0;
        var contracts = new List<ExecutionFeePhaseSummaryDto>();
        var rawRows = new List<(ushort ContractIndex, ulong Min, ulong Max, ulong Avg, ulong Median, ulong Agreed, int ReportCount)>();
        await using (var reader = await cmd.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                phaseTick = reader.GetFieldValue<ulong>(0);
                rawRows.Add((
                    reader.GetFieldValue<ushort>(1),
                    ToUInt64(reader.GetValue(2)),
                    ToUInt64(reader.GetValue(3)),
                    (ulong)Convert.ToDouble(reader.GetValue(4)),
                    (ulong)Convert.ToDouble(reader.GetValue(5)),
                    ToUInt64(reader.GetValue(6)),
                    Convert.ToInt32(reader.GetValue(7))
                ));
            }
        }

        // Single timestamp lookup for the phase tick
        DateTime? phaseTimestamp = null;
        if (phaseTick > 0)
        {
            var tsMap = await GetTickTimestampsAsync(epoch, new List<ulong> { phaseTick }, ct);
            tsMap.TryGetValue(phaseTick, out phaseTimestamp);
        }

        // Fetch raw per-computor reports for this phase, grouped by contract.
        // One row per (contract, computor). Used by the frontend heatmap.
        // Include tx_hash so the UI can link directly to the publishing tx.
        var reportsByContract = new Dictionary<ushort, List<ExecutionFeeContractEntryDto>>();
        await using (var rawCmd = _connection.CreateCommand())
        {
            rawCmd.CommandText = $@"
                SELECT contract_index, computor_index, reported_fee, tx_hash
                FROM execution_fee_reports FINAL
                WHERE epoch = {{epoch:UInt32}}
                  AND phase_number = {{phase:UInt32}}
                ORDER BY contract_index ASC, computor_index ASC";
            AddParam(rawCmd, "epoch", epoch);
            AddParam(rawCmd, "phase", phaseNumber);

            await using var reader = await rawCmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                var ci = reader.GetFieldValue<ushort>(0);
                var cmpIdx = reader.GetFieldValue<ushort>(1);
                var fee = reader.GetFieldValue<ulong>(2);
                var txHash = reader.IsDBNull(3) ? null : reader.GetString(3);

                if (!reportsByContract.TryGetValue(ci, out var list))
                {
                    list = new List<ExecutionFeeContractEntryDto>();
                    reportsByContract[ci] = list;
                }
                list.Add(new ExecutionFeeContractEntryDto(cmpIdx, fee, txHash));
            }
        }

        foreach (var r in rawRows)
        {
            reportsByContract.TryGetValue(r.ContractIndex, out var reports);
            contracts.Add(new ExecutionFeePhaseSummaryDto(
                phaseNumber, phaseTick, phaseTimestamp,
                r.ContractIndex, r.Min, r.Max, r.Avg, r.Median, r.Agreed, r.ReportCount, reports));
        }

        // Tx counts by (to_address, input_type) for the 676-tick window of this phase.
        // The pair identifies the actual contract procedure invoked — same resolution
        // as the tx-list filters. The publication tick (phaseTick) is the last tick
        // of the phase, so the window is [phaseTick - 675 .. phaseTick] inclusive.
        var txCountsByInputType = new List<PhaseInputTypeCountDto>();
        if (phaseTick >= 675)
        {
            var windowStart = phaseTick - 675;
            await using var txCmd = _connection.CreateCommand();
            // Standard transfers (input_type = 0) are aggregated together regardless of
            // destination — the destination doesn't change what they are. Contract calls
            // (input_type > 0) are still grouped per (to_address, input_type) so each
            // contract.procedure pair shows separately.
            txCmd.CommandText = $@"
                SELECT
                    if(input_type = 0, '', to_address) AS to_address,
                    input_type,
                    count() AS total_count,
                    countIf(executed = 1) AS executed_count
                FROM transactions
                WHERE epoch = {{epoch:UInt32}}
                  AND tick_number >= {{tickFrom:UInt64}}
                  AND tick_number <= {{tickTo:UInt64}}
                GROUP BY to_address, input_type
                ORDER BY total_count DESC";
            AddParam(txCmd, "epoch", epoch);
            AddParam(txCmd, "tickFrom", windowStart);
            AddParam(txCmd, "tickTo", phaseTick);

            await using var reader = await txCmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                txCountsByInputType.Add(new PhaseInputTypeCountDto(
                    reader.GetFieldValue<ushort>(1),
                    Convert.ToInt64(reader.GetValue(2)),
                    Convert.ToInt64(reader.GetValue(3)),
                    ToAddress: reader.GetString(0)
                ));
            }
        }

        return new ExecutionFeePhaseDetailDto(epoch, phaseNumber, phaseTick, contracts, txCountsByInputType);
    }

    /// <summary>
    /// Get empty tick numbers in a tick range.
    /// </summary>
    public async Task<List<ulong>> GetEmptyTicksInRangeAsync(
        ulong from, ulong to, CancellationToken ct = default)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"
            SELECT tick_number FROM ticks
            WHERE tick_number >= {from:UInt64}
              AND tick_number <= {to:UInt64}
              AND is_empty = 1
            ORDER BY tick_number ASC";
        AddParam(cmd, "from", from);
        AddParam(cmd, "to", to);

        var ticks = new List<ulong>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
            ticks.Add(reader.GetFieldValue<ulong>(0));
        return ticks;
    }

    /// <summary>
    /// Get tick vote snapshots for an epoch.
    /// If computorIndex is null, returns aggregated summary (min/max/avg/median/quorum per window).
    /// If computorIndex is set, returns that computor's vote progression.
    /// </summary>
    public async Task<TickVotesResponseDto> GetTickVotesAsync(
        uint epoch, int? computorIndex = null, CancellationToken ct = default)
    {
        if (computorIndex.HasValue)
        {
            // Per-computor view
            await using var cmd = _connection.CreateCommand();
            cmd.CommandText = $@"
                SELECT tick, accumulated_votes
                FROM tick_votes FINAL
                WHERE epoch = {{epoch:UInt32}}
                  AND computor_index = {{idx:UInt16}}
                ORDER BY tick ASC";
            AddParam(cmd, "epoch", epoch);
            AddParam(cmd, "idx", (ushort)computorIndex.Value);

            var items = new List<TickVoteComputorWindowDto>();
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                items.Add(new TickVoteComputorWindowDto(
                    reader.GetFieldValue<ulong>(0),
                    reader.GetFieldValue<ulong>(1)
                ));
            }

            return new TickVotesResponseDto(epoch, computorIndex, null, items);
        }
        else
        {
            // Aggregated summary per window
            await using var cmd = _connection.CreateCommand();
            cmd.CommandText = $@"
                SELECT
                    tick,
                    min(accumulated_votes) as min_votes,
                    max(accumulated_votes) as max_votes,
                    avg(accumulated_votes) as avg_votes,
                    median(accumulated_votes) as median_votes,
                    arrayElement(
                        arraySort(x -> -x, groupArray(accumulated_votes)),
                        {QubicConstants.Quorum}
                    ) as quorum_threshold
                FROM tick_votes FINAL
                WHERE epoch = {{epoch:UInt32}}
                GROUP BY tick
                ORDER BY tick ASC";
            AddParam(cmd, "epoch", epoch);

            var items = new List<TickVoteWindowDto>();
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                items.Add(new TickVoteWindowDto(
                    reader.GetFieldValue<ulong>(0),
                    ToUInt64(reader.GetValue(1)),
                    ToUInt64(reader.GetValue(2)),
                    ToUInt64(reader.GetValue(3)),
                    ToUInt64(reader.GetValue(4)),
                    ToUInt64(reader.GetValue(5))
                ));
            }

            return new TickVotesResponseDto(epoch, null, items, null);
        }
    }

    /// <summary>
    /// Get tick vote progression for multiple computors + their sum.
    /// </summary>
    public async Task<TickVoteCompareResponseDto> GetTickVotesCompareAsync(
        uint epoch, List<int> indices, CancellationToken ct = default)
    {
        // Build IN clause
        var inList = string.Join(",", indices);

        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            SELECT tick, computor_index, accumulated_votes
            FROM tick_votes FINAL
            WHERE epoch = {{epoch:UInt32}}
              AND computor_index IN ({inList})
            ORDER BY tick ASC, computor_index ASC";
        AddParam(cmd, "epoch", epoch);

        // Collect raw data grouped by tick
        var tickData = new SortedDictionary<ulong, Dictionary<int, ulong>>();

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var tick = reader.GetFieldValue<ulong>(0);
            var idx = (int)reader.GetFieldValue<ushort>(1);
            var votes = reader.GetFieldValue<ulong>(2);

            if (!tickData.TryGetValue(tick, out var compMap))
            {
                compMap = new Dictionary<int, ulong>();
                tickData[tick] = compMap;
            }
            compMap[idx] = votes;
        }

        var ticks = tickData.Keys.ToList();

        // Build per-computor series
        var computors = indices.Select(idx => new TickVoteCompareEntryDto(
            idx,
            ticks.Select(t => new TickVoteComputorWindowDto(
                t,
                tickData[t].GetValueOrDefault(idx, 0UL)
            )).ToList()
        )).ToList();

        // Build sum line
        var sum = ticks.Select(t =>
        {
            ulong total = 0;
            foreach (var idx in indices)
                total += tickData[t].GetValueOrDefault(idx, 0UL);
            return new TickVoteComputorWindowDto(t, total);
        }).ToList();

        return new TickVoteCompareResponseDto(epoch, indices, ticks, computors, sum);
    }

    // =====================================================
    // ORACLE REVENUE ANALYTICS
    // =====================================================
    private const int OracleQuorum = QubicConstants.Quorum; // 451

    /// <summary>
    /// Whether raw oracle events still exist for this epoch (i.e. not yet pruned).
    /// Used by all oracle endpoints to decide between raw computation vs aggregate fallback.
    /// </summary>
    private async Task<bool> OracleRawEventsAvailableAsync(uint epoch, CancellationToken ct)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $"SELECT count() FROM oracle_query_events WHERE epoch = {{epoch:UInt32}} LIMIT 1";
        AddParam(cmd, "epoch", epoch);
        var result = await cmd.ExecuteScalarAsync(ct);
        return Convert.ToInt64(result) > 0;
    }

    /// <summary>
    /// Per-computor forgery leaderboard across [epochFrom, epochTo]. A forgery
    /// means the commit's reply_digest matched the eventual reveal but its
    /// knowledge_proof can't be reproduced — i.e. the committor copied the
    /// digest from a peer without knowing the reply. Definitive cheating
    /// evidence (the protocol drops these so they earn nothing, but they
    /// went on chain).
    /// </summary>
    public async Task<OracleForgeryLeaderboardDto> GetOracleForgeryLeaderboardAsync(
        uint epochFrom, uint epochTo, CancellationToken ct = default)
    {
        if (epochTo < epochFrom) (epochFrom, epochTo) = (epochTo, epochFrom);

        // Headline totals
        long totalForgeries = 0, totalQueriesVerified = 0, totalQueriesWithForgeries = 0;
        await using (var totalsCmd = _connection.CreateCommand())
        {
            totalsCmd.CommandText = $@"
                SELECT
                    sumIf(matching_digest_kp_forged, 1)                 AS total_forgeries,
                    count()                                             AS queries_verified,
                    countIf(matching_digest_kp_forged > 0)              AS queries_with_forgeries
                FROM oracle_kp_verifications FINAL
                WHERE epoch BETWEEN {{ef:UInt32}} AND {{et:UInt32}}";
            AddParam(totalsCmd, "ef", epochFrom);
            AddParam(totalsCmd, "et", epochTo);

            await using var reader = await totalsCmd.ExecuteReaderAsync(ct);
            if (await reader.ReadAsync(ct))
            {
                totalForgeries = reader.IsDBNull(0) ? 0 : Convert.ToInt64(reader.GetValue(0));
                totalQueriesVerified = reader.IsDBNull(1) ? 0 : Convert.ToInt64(reader.GetValue(1));
                totalQueriesWithForgeries = reader.IsDBNull(2) ? 0 : Convert.ToInt64(reader.GetValue(2));
            }
        }

        // Per-computor breakdown. Join against oracle_computor_summary to
        // compute the forgery rate (forgeries / total commits attempted).
        var rows = new List<OracleForgeryComputorEntryDto>();
        await using (var cmd = _connection.CreateCommand())
        {
            cmd.CommandText = $@"
                WITH forgeries AS (
                    SELECT computor_index,
                           count()                         AS forgery_count,
                           uniqExact(query_id)             AS forgery_queries
                    FROM oracle_kp_forgeries FINAL
                    WHERE epoch BETWEEN {{ef:UInt32}} AND {{et:UInt32}}
                    GROUP BY computor_index
                ), commits AS (
                    SELECT computor_index, sum(commit_count) AS total_commits
                    FROM oracle_computor_summary FINAL
                    WHERE epoch BETWEEN {{ef:UInt32}} AND {{et:UInt32}}
                    GROUP BY computor_index
                )
                SELECT f.computor_index,
                       f.forgery_count,
                       f.forgery_queries,
                       coalesce(c.total_commits, 0) AS total_commits
                FROM forgeries f
                LEFT JOIN commits c ON c.computor_index = f.computor_index
                ORDER BY f.forgery_count DESC, f.computor_index ASC";
            AddParam(cmd, "ef", epochFrom);
            AddParam(cmd, "et", epochTo);

            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                var idx = reader.GetFieldValue<ushort>(0);
                var fcount = Convert.ToInt64(reader.GetValue(1));
                var fqueries = Convert.ToInt64(reader.GetValue(2));
                var total = Convert.ToInt64(reader.GetValue(3));
                rows.Add(new OracleForgeryComputorEntryDto(
                    ComputorIndex: idx,
                    Address: null,        // computor address/label resolved at controller layer if available
                    Label: null,
                    ForgeryCount: fcount,
                    ForgeryQueries: fqueries,
                    TotalCommits: total,
                    ForgeryRate: total > 0 ? (double)fcount / total : 0.0));
            }
        }

        return new OracleForgeryLeaderboardDto(
            EpochFrom: epochFrom,
            EpochTo: epochTo,
            TotalForgeries: totalForgeries,
            TotalQueriesVerified: totalQueriesVerified,
            TotalQueriesWithForgeries: totalQueriesWithForgeries,
            Computors: rows);
    }

    /// <summary>
    /// Per-forgery details — useful for drilling into a suspect computor.
    /// </summary>
    public async Task<List<OracleForgeryDetailDto>> GetOracleForgeryDetailsAsync(
        uint epochFrom, uint epochTo, ushort? computorIndex, int limit, CancellationToken ct = default)
    {
        if (epochTo < epochFrom) (epochFrom, epochTo) = (epochTo, epochFrom);
        if (limit < 1 || limit > 1000) limit = 200;

        var results = new List<OracleForgeryDetailDto>();
        await using var cmd = _connection.CreateCommand();
        var compFilter = computorIndex.HasValue ? "AND computor_index = {ci:UInt16}" : "";
        cmd.CommandText = $@"
            SELECT epoch, query_id, computor_index,
                   committed_digest, committed_kp, expected_kp,
                   tick_number, detected_at
            FROM oracle_kp_forgeries FINAL
            WHERE epoch BETWEEN {{ef:UInt32}} AND {{et:UInt32}}
              {compFilter}
            ORDER BY epoch DESC, query_id DESC
            LIMIT {{lim:UInt32}}";
        AddParam(cmd, "ef", epochFrom);
        AddParam(cmd, "et", epochTo);
        if (computorIndex.HasValue) AddParam(cmd, "ci", computorIndex.Value);
        AddParam(cmd, "lim", (uint)limit);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            results.Add(new OracleForgeryDetailDto(
                Epoch: reader.GetFieldValue<uint>(0),
                QueryId: reader.GetFieldValue<ulong>(1),
                ComputorIndex: reader.GetFieldValue<ushort>(2),
                Address: null,
                Label: null,
                CommittedDigest: reader.GetString(3),
                CommittedKp: reader.GetString(4),
                ExpectedKp: reader.GetString(5),
                TickNumber: reader.GetFieldValue<ulong>(6),
                DetectedAt: reader.GetDateTime(7)));
        }
        return results;
    }

    public async Task<OracleEpochSummaryDto> GetOracleEpochSummaryAsync(uint epoch, CancellationToken ct = default)
    {
        // Try aggregates first
        long totalQueries = 0, totalCommits = 0, totalReveals = 0;
        var computors = new List<OracleComputorEntryDto>();

        await using (var aggCmd = _connection.CreateCommand())
        {
            aggCmd.CommandText = $@"
                SELECT computor_index, commit_count, reveal_count, estimated_points, avg_tick_offset, participations
                FROM oracle_computor_summary FINAL
                WHERE epoch = {{epoch:UInt32}}
                ORDER BY estimated_points DESC, computor_index ASC";
            AddParam(aggCmd, "epoch", epoch);

            await using var reader = await aggCmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                computors.Add(new OracleComputorEntryDto(
                    reader.GetFieldValue<ushort>(0),
                    Convert.ToInt64(reader.GetValue(1)),
                    Convert.ToInt64(reader.GetValue(2)),
                    Convert.ToInt64(reader.GetValue(3)),
                    0u, // OracleFactor — populated below from full distribution
                    Convert.ToDouble(reader.GetValue(4)),
                    Convert.ToInt64(reader.GetValue(5))
                ));
            }
        }

        var fromAggregates = computors.Count > 0;

        if (fromAggregates)
        {
            // Pull totals from query summary
            await using var qCmd = _connection.CreateCommand();
            qCmd.CommandText = $@"
                SELECT count() AS qs, sum(total_commits) AS c, sum(total_reveals) AS r
                FROM oracle_query_summary FINAL
                WHERE epoch = {{epoch:UInt32}}";
            AddParam(qCmd, "epoch", epoch);
            await using var reader = await qCmd.ExecuteReaderAsync(ct);
            if (await reader.ReadAsync(ct))
            {
                totalQueries = Convert.ToInt64(reader.GetValue(0));
                totalCommits = Convert.ToInt64(reader.GetValue(1));
                totalReveals = Convert.ToInt64(reader.GetValue(2));
            }
        }
        else
        {
            // Compute on the fly from raw events (current epoch path)
            (totalQueries, totalCommits, totalReveals, computors) = await ComputeOracleEpochSummaryFromRawAsync(epoch, ct);
        }

        // Compute V2 oracle revenue factor (0..1024) per computor — needs all 676
        // scores to know the rank-451 quorum threshold. Pad missing computors with 0.
        if (computors.Count > 0)
        {
            var scores = new ulong[OracleRevenueFactor.N];
            foreach (var c in computors)
            {
                if (c.ComputorIndex >= 0 && c.ComputorIndex < OracleRevenueFactor.N)
                    scores[c.ComputorIndex] = (ulong)Math.Max(0, c.EstimatedPoints);
            }
            var factors = OracleRevenueFactor.ComputeFactors(scores);
            computors = computors
                .Select(c => c with { OracleFactor = (uint)factors[c.ComputorIndex] })
                .ToList();
        }

        return new OracleEpochSummaryDto(
            epoch, totalQueries, totalCommits, totalReveals, fromAggregates, computors);
    }

    private async Task<(long Queries, long Commits, long Reveals, List<OracleComputorEntryDto> Computors)>
        ComputeOracleEpochSummaryFromRawAsync(uint epoch, CancellationToken ct)
    {
        long queries = 0, commits = 0, reveals = 0;
        var computors = new List<OracleComputorEntryDto>();

        // Totals
        await using (var totalsCmd = _connection.CreateCommand())
        {
            totalsCmd.CommandText = $@"
                SELECT
                    uniqExactIf(query_id, event_type = 0) AS queries,
                    countIf(event_type = 0) AS commits,
                    countIf(event_type = 1) AS reveals
                FROM oracle_query_events
                WHERE epoch = {{epoch:UInt32}}";
            AddParam(totalsCmd, "epoch", epoch);
            await using var reader = await totalsCmd.ExecuteReaderAsync(ct);
            if (await reader.ReadAsync(ct))
            {
                queries = Convert.ToInt64(reader.GetValue(0));
                commits = Convert.ToInt64(reader.GetValue(1));
                reveals = Convert.ToInt64(reader.GetValue(2));
            }
        }

        // Per-computor stats with on-the-fly quorum cutoff per query
        await using (var cmd = _connection.CreateCommand())
        {
            cmd.CommandText = $@"
                WITH per_query AS (
                    SELECT
                        query_id,
                        minIf(tick_number, event_type = 0) AS first_commit_tick,
                        if(countIf(event_type = 0) >= {OracleQuorum},
                           arrayElement(arraySort(groupArrayIf(tick_number, event_type = 0)), {OracleQuorum}),
                           0) AS quorum_cutoff_tick
                    FROM oracle_query_events
                    WHERE epoch = {{epoch:UInt32}}
                    GROUP BY query_id
                )
                SELECT
                    e.computor_index,
                    countIf(e.event_type = 0) AS commit_count,
                    countIf(e.event_type = 1) AS reveal_count,
                    countIf(e.event_type = 0 AND
                            (q.quorum_cutoff_tick = 0 OR e.tick_number <= q.quorum_cutoff_tick)) AS estimated_points,
                    avgIf(toFloat32(e.tick_number - q.first_commit_tick), e.event_type = 0) AS avg_offset,
                    uniqExactIf(e.query_id, e.event_type = 0) AS participations
                FROM oracle_query_events e
                LEFT JOIN per_query AS q ON q.query_id = e.query_id
                WHERE e.epoch = {{epoch:UInt32}}
                GROUP BY e.computor_index
                ORDER BY estimated_points DESC, e.computor_index ASC";
            AddParam(cmd, "epoch", epoch);

            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                computors.Add(new OracleComputorEntryDto(
                    reader.GetFieldValue<ushort>(0),
                    Convert.ToInt64(reader.GetValue(1)),
                    Convert.ToInt64(reader.GetValue(2)),
                    Convert.ToInt64(reader.GetValue(3)),
                    0u, // OracleFactor — populated by caller
                    Convert.ToDouble(reader.GetValue(4)),
                    Convert.ToInt64(reader.GetValue(5))
                ));
            }
        }

        return (queries, commits, reveals, computors);
    }

    public async Task<OracleQueryListDto> GetOracleQueryListAsync(
        uint epoch, int limit, int offset, CancellationToken ct = default)
    {
        // Aggregates path
        await using (var countCmd = _connection.CreateCommand())
        {
            countCmd.CommandText = $@"SELECT count() FROM oracle_query_summary FINAL WHERE epoch = {{epoch:UInt32}}";
            AddParam(countCmd, "epoch", epoch);
            var aggCount = Convert.ToInt64(await countCmd.ExecuteScalarAsync(ct));

            if (aggCount > 0)
            {
                var items = new List<OracleQueryListEntryDto>();
                await using var listCmd = _connection.CreateCommand();
                listCmd.CommandText = $@"
                    SELECT query_id, first_commit_tick, last_commit_tick, quorum_cutoff_tick,
                           total_commits, total_reveals, commits_in_quorum, unique_committors
                    FROM oracle_query_summary FINAL
                    WHERE epoch = {{epoch:UInt32}}
                    ORDER BY first_commit_tick DESC, query_id DESC
                    LIMIT {{lim:UInt32}} OFFSET {{off:UInt32}}";
                AddParam(listCmd, "epoch", epoch);
                AddParam(listCmd, "lim", (uint)limit);
                AddParam(listCmd, "off", (uint)offset);

                await using var reader = await listCmd.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    items.Add(new OracleQueryListEntryDto(
                        reader.GetFieldValue<ulong>(0),
                        reader.GetFieldValue<ulong>(1),
                        reader.GetFieldValue<ulong>(2),
                        reader.GetFieldValue<ulong>(3),
                        Convert.ToInt64(reader.GetValue(4)),
                        Convert.ToInt64(reader.GetValue(5)),
                        Convert.ToInt64(reader.GetValue(6)),
                        Convert.ToInt64(reader.GetValue(7))
                    ));
                }
                return new OracleQueryListDto(epoch, aggCount, true, items);
            }
        }

        // Compute on the fly from raw events
        return await ComputeOracleQueryListFromRawAsync(epoch, limit, offset, ct);
    }

    private async Task<OracleQueryListDto> ComputeOracleQueryListFromRawAsync(
        uint epoch, int limit, int offset, CancellationToken ct)
    {
        long total = 0;
        await using (var countCmd = _connection.CreateCommand())
        {
            countCmd.CommandText = $@"
                SELECT uniqExact(query_id) FROM oracle_query_events
                WHERE epoch = {{epoch:UInt32}} AND event_type = 0";
            AddParam(countCmd, "epoch", epoch);
            total = Convert.ToInt64(await countCmd.ExecuteScalarAsync(ct));
        }

        var items = new List<OracleQueryListEntryDto>();
        // Build groupings in a CTE so we can reference the sorted commit_ticks array
        // multiple times (computing both quorum_cutoff_tick AND commits_in_quorum from it)
        // without nesting aggregate functions.
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            WITH g AS (
                SELECT
                    query_id,
                    minIf(tick_number, event_type = 0) AS first_commit_tick,
                    maxIf(tick_number, event_type = 0) AS last_commit_tick,
                    arraySort(groupArrayIf(tick_number, event_type = 0)) AS commit_ticks,
                    countIf(event_type = 0) AS total_commits,
                    countIf(event_type = 1) AS total_reveals,
                    uniqExactIf(computor_index, event_type = 0) AS unique_committors
                FROM oracle_query_events
                WHERE epoch = {{epoch:UInt32}}
                GROUP BY query_id
            )
            SELECT
                query_id,
                first_commit_tick,
                last_commit_tick,
                if(total_commits >= {OracleQuorum},
                   arrayElement(commit_ticks, {OracleQuorum}),
                   0) AS quorum_cutoff_tick,
                total_commits,
                total_reveals,
                if(total_commits >= {OracleQuorum},
                   arrayCount(t -> t <= arrayElement(commit_ticks, {OracleQuorum}), commit_ticks),
                   total_commits) AS commits_in_quorum,
                unique_committors
            FROM g
            ORDER BY first_commit_tick DESC, query_id DESC
            LIMIT {{lim:UInt32}} OFFSET {{off:UInt32}}";
        AddParam(cmd, "epoch", epoch);
        AddParam(cmd, "lim", (uint)limit);
        AddParam(cmd, "off", (uint)offset);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            items.Add(new OracleQueryListEntryDto(
                reader.GetFieldValue<ulong>(0),
                reader.GetFieldValue<ulong>(1),
                reader.GetFieldValue<ulong>(2),
                reader.GetFieldValue<ulong>(3),
                Convert.ToInt64(reader.GetValue(4)),
                Convert.ToInt64(reader.GetValue(5)),
                Convert.ToInt64(reader.GetValue(6)),
                Convert.ToInt64(reader.GetValue(7))
            ));
        }

        return new OracleQueryListDto(epoch, total, false, items);
    }

    public async Task<OracleQueryDetailDto?> GetOracleQueryDetailAsync(
        uint epoch, ulong queryId, CancellationToken ct = default)
    {
        var hasRaw = await OracleRawEventsAvailableAsync(epoch, ct);

        // Always pull the summary header (works for both aggregate and current-epoch paths
        // — for current epoch we compute it from raw)
        ulong firstCommit = 0, lastCommit = 0, cutoff = 0;
        long totalCommits = 0, totalReveals = 0, commitsInQuorum = 0;

        // Try aggregates first
        await using (var sumCmd = _connection.CreateCommand())
        {
            sumCmd.CommandText = $@"
                SELECT first_commit_tick, last_commit_tick, quorum_cutoff_tick,
                       total_commits, total_reveals, commits_in_quorum
                FROM oracle_query_summary FINAL
                WHERE epoch = {{epoch:UInt32}} AND query_id = {{q:UInt64}}";
            AddParam(sumCmd, "epoch", epoch);
            AddParam(sumCmd, "q", queryId);
            await using var reader = await sumCmd.ExecuteReaderAsync(ct);
            if (await reader.ReadAsync(ct))
            {
                firstCommit = reader.GetFieldValue<ulong>(0);
                lastCommit = reader.GetFieldValue<ulong>(1);
                cutoff = reader.GetFieldValue<ulong>(2);
                totalCommits = Convert.ToInt64(reader.GetValue(3));
                totalReveals = Convert.ToInt64(reader.GetValue(4));
                commitsInQuorum = Convert.ToInt64(reader.GetValue(5));
            }
        }

        // If summary missing AND raw available, compute from raw
        if (totalCommits == 0 && hasRaw)
        {
            await using var rawCmd = _connection.CreateCommand();
            rawCmd.CommandText = $@"
                WITH g AS (
                    SELECT
                        minIf(tick_number, event_type = 0) AS first_commit_tick,
                        maxIf(tick_number, event_type = 0) AS last_commit_tick,
                        arraySort(groupArrayIf(tick_number, event_type = 0)) AS commit_ticks,
                        countIf(event_type = 0) AS total_commits,
                        countIf(event_type = 1) AS total_reveals
                    FROM oracle_query_events
                    WHERE epoch = {{epoch:UInt32}} AND query_id = {{q:UInt64}}
                )
                SELECT
                    first_commit_tick, last_commit_tick,
                    if(total_commits >= {OracleQuorum},
                       arrayElement(commit_ticks, {OracleQuorum}), 0) AS quorum_cutoff_tick,
                    total_commits, total_reveals,
                    if(total_commits >= {OracleQuorum},
                       arrayCount(t -> t <= arrayElement(commit_ticks, {OracleQuorum}), commit_ticks),
                       total_commits) AS commits_in_quorum
                FROM g";
            AddParam(rawCmd, "epoch", epoch);
            AddParam(rawCmd, "q", queryId);
            await using var reader = await rawCmd.ExecuteReaderAsync(ct);
            if (await reader.ReadAsync(ct))
            {
                firstCommit = reader.IsDBNull(0) ? 0 : reader.GetFieldValue<ulong>(0);
                lastCommit = reader.IsDBNull(1) ? 0 : reader.GetFieldValue<ulong>(1);
                cutoff = reader.IsDBNull(2) ? 0 : reader.GetFieldValue<ulong>(2);
                totalCommits = Convert.ToInt64(reader.GetValue(3));
                totalReveals = Convert.ToInt64(reader.GetValue(4));
                commitsInQuorum = Convert.ToInt64(reader.GetValue(5));
            }
        }

        if (totalCommits == 0 && totalReveals == 0)
            return null;

        var tickHistogram = new List<OracleQueryTickHistogramDto>();
        var computors = new List<OracleQueryComputorEntryDto>();

        if (hasRaw)
        {
            // Tick histogram
            await using (var histCmd = _connection.CreateCommand())
            {
                histCmd.CommandText = $@"
                    SELECT tick_number, count() AS commit_count
                    FROM oracle_query_events
                    WHERE epoch = {{epoch:UInt32}} AND query_id = {{q:UInt64}} AND event_type = 0
                    GROUP BY tick_number
                    ORDER BY tick_number ASC";
                AddParam(histCmd, "epoch", epoch);
                AddParam(histCmd, "q", queryId);
                await using var reader = await histCmd.ExecuteReaderAsync(ct);
                long cum = 0;
                while (await reader.ReadAsync(ct))
                {
                    var tick = reader.GetFieldValue<ulong>(0);
                    var cnt = Convert.ToInt64(reader.GetValue(1));
                    cum += cnt;
                    tickHistogram.Add(new OracleQueryTickHistogramDto(tick, cnt, cum));
                }
            }

            // Per-computor entries (commits joined with reveals by query+computor)
            await using (var entriesCmd = _connection.CreateCommand())
            {
                entriesCmd.CommandText = $@"
                    SELECT
                        computor_index,
                        anyIf(tick_number, event_type = 0) AS commit_tick,
                        anyIf(tick_number, event_type = 1) AS reveal_tick,
                        anyIf(tx_hash, event_type = 0) AS commit_tx_hash
                    FROM oracle_query_events
                    WHERE epoch = {{epoch:UInt32}} AND query_id = {{q:UInt64}}
                    GROUP BY computor_index";
                AddParam(entriesCmd, "epoch", epoch);
                AddParam(entriesCmd, "q", queryId);

                var raw = new List<(int Idx, ulong CommitTick, ulong RevealTick, string TxHash)>();
                await using var reader = await entriesCmd.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    raw.Add((
                        reader.GetFieldValue<ushort>(0),
                        reader.IsDBNull(1) ? 0 : reader.GetFieldValue<ulong>(1),
                        reader.IsDBNull(2) ? 0 : reader.GetFieldValue<ulong>(2),
                        reader.IsDBNull(3) ? "" : reader.GetString(3)
                    ));
                }

                // Sort by commit tick to compute rank (no commit → rank null, sort last)
                var ranked = raw
                    .Select((r, _) => r)
                    .OrderBy(r => r.CommitTick == 0 ? ulong.MaxValue : r.CommitTick)
                    .ThenBy(r => r.Idx)
                    .ToList();

                int rank = 0;
                foreach (var r in ranked)
                {
                    int? rankOrNull = null;
                    long? offsetOrNull = null;
                    bool inQuorum = false;
                    if (r.CommitTick != 0)
                    {
                        rank++;
                        rankOrNull = rank;
                        offsetOrNull = (long)(r.CommitTick - firstCommit);
                        inQuorum = cutoff == 0 || r.CommitTick <= cutoff;
                    }
                    computors.Add(new OracleQueryComputorEntryDto(
                        r.Idx,
                        r.CommitTick == 0 ? null : r.CommitTick,
                        r.RevealTick == 0 ? null : r.RevealTick,
                        rankOrNull,
                        inQuorum,
                        offsetOrNull,
                        string.IsNullOrEmpty(r.TxHash) ? null : r.TxHash
                    ));
                }
            }
        }

        // Decode the originating tick from the query_id (query_id = (tick << 31) | txIndex)
        // and look up candidate originating txs — those are input_type=10 (OracleUserQuery)
        // at that tick. Usually one candidate; the user can correlate by destination
        // (subscriber contract) if there are multiple.
        var queryTick = (ulong)(queryId >> 31);
        var originatingTxs = new List<OracleQueryOriginatingTxDto>();
        await using (var origCmd = _connection.CreateCommand())
        {
            origCmd.CommandText = @"
                SELECT hash, tick_number, from_address, to_address, amount,
                       input_data, timestamp, executed
                FROM transactions
                WHERE epoch = {epoch:UInt32}
                  AND tick_number = {tick:UInt64}
                  AND input_type = 10
                ORDER BY hash";
            AddParam(origCmd, "epoch", epoch);
            AddParam(origCmd, "tick", queryTick);
            await using var r = await origCmd.ExecuteReaderAsync(ct);
            while (await r.ReadAsync(ct))
            {
                originatingTxs.Add(new OracleQueryOriginatingTxDto(
                    r.GetString(0),
                    r.GetFieldValue<ulong>(1),
                    r.GetString(2),
                    r.GetString(3),
                    r.GetFieldValue<ulong>(4),
                    r.GetString(5),
                    r.GetDateTime(6),
                    r.GetFieldValue<byte>(7) == 1
                ));
            }
        }

        // Distributions of reply_digest values among commits and reveals.
        // Only meaningful when raw events are still available.
        List<OracleQueryReplyDigestEntryDto>? commitDigests = null;
        List<OracleQueryReplyDigestEntryDto>? revealDigests = null;
        if (hasRaw)
        {
            async Task<List<OracleQueryReplyDigestEntryDto>> FetchDigests(int eventType)
            {
                var list = new List<OracleQueryReplyDigestEntryDto>();
                await using var cmd = _connection.CreateCommand();
                cmd.CommandText = @"
                    SELECT reply_digest, count() AS c
                    FROM oracle_query_events
                    WHERE epoch = {epoch:UInt32}
                      AND query_id = {q:UInt64}
                      AND event_type = {et:UInt8}
                      AND reply_digest != ''
                    GROUP BY reply_digest
                    ORDER BY c DESC
                    LIMIT 5";
                AddParam(cmd, "epoch", epoch);
                AddParam(cmd, "q", queryId);
                AddParam(cmd, "et", (byte)eventType);
                await using var r = await cmd.ExecuteReaderAsync(ct);
                while (await r.ReadAsync(ct))
                {
                    list.Add(new OracleQueryReplyDigestEntryDto(
                        r.GetString(0),
                        Convert.ToInt64(r.GetValue(1))
                    ));
                }
                return list;
            }

            commitDigests = await FetchDigests(0);
            revealDigests = await FetchDigests(1);
            if (commitDigests.Count == 0) commitDigests = null;
            if (revealDigests.Count == 0) revealDigests = null;
        }

        // Revealed answers — JOIN reveal events to the transactions table to get
        // the actual payload. Each reveal tx's input_data is queryId(8 bytes) +
        // answer(N bytes), all hex-encoded — so we strip the first 16 hex chars
        // to isolate just the answer. Groups identical payloads to expose
        // consensus and any disagreement.
        List<OracleQueryRevealedAnswerDto>? revealedAnswers = null;
        if (hasRaw)
        {
            var answers = new List<OracleQueryRevealedAnswerDto>();
            await using var cmd = _connection.CreateCommand();
            cmd.CommandText = @"
                SELECT
                    lower(substring(t.input_data, 17)) AS answer_hex,
                    count() AS c
                FROM oracle_query_events e
                INNER JOIN (
                    SELECT hash, input_data
                    FROM transactions
                    WHERE epoch = {epoch:UInt32}
                      AND input_type = 7
                ) t ON t.hash = e.tx_hash
                WHERE e.epoch = {epoch:UInt32}
                  AND e.query_id = {q:UInt64}
                  AND e.event_type = 1
                  AND length(t.input_data) > 16
                GROUP BY answer_hex
                ORDER BY c DESC
                LIMIT 5";
            AddParam(cmd, "epoch", epoch);
            AddParam(cmd, "q", queryId);
            await using var r = await cmd.ExecuteReaderAsync(ct);
            while (await r.ReadAsync(ct))
            {
                var hex = r.GetString(0);
                answers.Add(new OracleQueryRevealedAnswerDto(
                    AnswerHex: hex,
                    LengthBytes: hex.Length / 2,
                    ComputorCount: Convert.ToInt64(r.GetValue(1))
                ));
            }
            if (answers.Count > 0) revealedAnswers = answers;
        }

        return new OracleQueryDetailDto(
            epoch, queryId, firstCommit, lastCommit, cutoff,
            totalCommits, totalReveals, commitsInQuorum,
            hasRaw, tickHistogram, computors,
            originatingTxs, commitDigests, revealDigests, revealedAnswers);
    }

    public async Task<OracleComputorProfileDto?> GetOracleComputorProfileAsync(
        uint epoch, int computorIndex, int limit = 100, int offset = 0, CancellationToken ct = default)
    {
        // Try aggregate row first
        long commits = 0, reveals = 0, points = 0, parts = 0;
        double avgOffset = 0;
        bool foundAgg = false;
        await using (var aggCmd = _connection.CreateCommand())
        {
            aggCmd.CommandText = $@"
                SELECT commit_count, reveal_count, estimated_points, avg_tick_offset, participations
                FROM oracle_computor_summary FINAL
                WHERE epoch = {{epoch:UInt32}} AND computor_index = {{c:UInt16}}";
            AddParam(aggCmd, "epoch", epoch);
            AddParam(aggCmd, "c", (ushort)computorIndex);
            await using var reader = await aggCmd.ExecuteReaderAsync(ct);
            if (await reader.ReadAsync(ct))
            {
                commits = Convert.ToInt64(reader.GetValue(0));
                reveals = Convert.ToInt64(reader.GetValue(1));
                points = Convert.ToInt64(reader.GetValue(2));
                avgOffset = Convert.ToDouble(reader.GetValue(3));
                parts = Convert.ToInt64(reader.GetValue(4));
                foundAgg = true;
            }
        }

        var hasRaw = await OracleRawEventsAvailableAsync(epoch, ct);
        var queries = new List<OracleComputorQueryEntryDto>();
        long totalQueries = 0;

        if (hasRaw)
        {
            // If no aggregate row, recompute the totals from raw too
            if (!foundAgg)
            {
                await using var totalsCmd = _connection.CreateCommand();
                totalsCmd.CommandText = $@"
                    WITH per_query AS (
                        SELECT
                            query_id,
                            minIf(tick_number, event_type = 0) AS first_commit_tick,
                            if(countIf(event_type = 0) >= {OracleQuorum},
                               arrayElement(arraySort(groupArrayIf(tick_number, event_type = 0)), {OracleQuorum}),
                               0) AS quorum_cutoff_tick
                        FROM oracle_query_events
                        WHERE epoch = {{epoch:UInt32}}
                        GROUP BY query_id
                    )
                    SELECT
                        countIf(e.event_type = 0) AS commit_count,
                        countIf(e.event_type = 1) AS reveal_count,
                        countIf(e.event_type = 0 AND
                                (q.quorum_cutoff_tick = 0 OR e.tick_number <= q.quorum_cutoff_tick)) AS estimated_points,
                        avgIf(toFloat32(e.tick_number - q.first_commit_tick), e.event_type = 0) AS avg_offset,
                        uniqExactIf(e.query_id, e.event_type = 0) AS participations
                    FROM oracle_query_events e
                    LEFT JOIN per_query AS q ON q.query_id = e.query_id
                    WHERE e.epoch = {{epoch:UInt32}} AND e.computor_index = {{c:UInt16}}";
                AddParam(totalsCmd, "epoch", epoch);
                AddParam(totalsCmd, "c", (ushort)computorIndex);

                await using var reader = await totalsCmd.ExecuteReaderAsync(ct);
                if (await reader.ReadAsync(ct))
                {
                    commits = Convert.ToInt64(reader.GetValue(0));
                    reveals = Convert.ToInt64(reader.GetValue(1));
                    points = Convert.ToInt64(reader.GetValue(2));
                    avgOffset = Convert.ToDouble(reader.GetValue(3));
                    parts = Convert.ToInt64(reader.GetValue(4));
                }
            }

            // Total count of distinct queries this computor committed in this epoch — used for paging.
            await using (var countCmd = _connection.CreateCommand())
            {
                countCmd.CommandText = $@"
                    SELECT uniqExact(query_id)
                    FROM oracle_query_events
                    WHERE epoch = {{epoch:UInt32}} AND computor_index = {{c:UInt16}} AND event_type = 0";
                AddParam(countCmd, "epoch", epoch);
                AddParam(countCmd, "c", (ushort)computorIndex);
                var r = await countCmd.ExecuteScalarAsync(ct);
                totalQueries = r == null || r == DBNull.Value ? 0 : Convert.ToInt64(r);
            }

            // Per-query rows for the computor (paged)
            await using var perQ = _connection.CreateCommand();
            perQ.CommandText = $@"
                WITH per_query AS (
                    SELECT
                        query_id,
                        minIf(tick_number, event_type = 0) AS first_commit_tick,
                        if(countIf(event_type = 0) >= {OracleQuorum},
                           arrayElement(arraySort(groupArrayIf(tick_number, event_type = 0)), {OracleQuorum}),
                           0) AS quorum_cutoff_tick,
                        groupArrayIf(tick_number, event_type = 0) AS commit_ticks
                    FROM oracle_query_events
                    WHERE epoch = {{epoch:UInt32}}
                    GROUP BY query_id
                ),
                me AS (
                    SELECT
                        query_id,
                        anyIf(tick_number, event_type = 0) AS my_commit_tick,
                        anyIf(timestamp, event_type = 0) AS my_commit_timestamp
                    FROM oracle_query_events
                    WHERE epoch = {{epoch:UInt32}} AND computor_index = {{c:UInt16}} AND event_type = 0
                    GROUP BY query_id
                )
                SELECT
                    me.query_id,
                    me.my_commit_tick,
                    me.my_commit_timestamp,
                    -- 1-based rank of my_commit_tick within sorted commit_ticks (count of strictly-earlier + 1)
                    arrayCount(t -> t < me.my_commit_tick, p.commit_ticks) + 1 AS rank,
                    p.quorum_cutoff_tick = 0 OR me.my_commit_tick <= p.quorum_cutoff_tick AS is_in_quorum,
                    me.my_commit_tick - p.first_commit_tick AS ticks_after_first
                FROM me
                JOIN per_query AS p ON p.query_id = me.query_id
                ORDER BY me.my_commit_tick DESC, me.query_id DESC
                LIMIT {{limit:UInt32}} OFFSET {{offset:UInt32}}";
            AddParam(perQ, "epoch", epoch);
            AddParam(perQ, "c", (ushort)computorIndex);
            AddParam(perQ, "limit", (uint)Math.Clamp(limit, 1, 1000));
            AddParam(perQ, "offset", (uint)Math.Max(0, offset));

            await using var reader2 = await perQ.ExecuteReaderAsync(ct);
            while (await reader2.ReadAsync(ct))
            {
                queries.Add(new OracleComputorQueryEntryDto(
                    reader2.GetFieldValue<ulong>(0),
                    reader2.GetFieldValue<ulong>(1),
                    reader2.GetFieldValue<DateTime>(2),
                    Convert.ToInt32(reader2.GetValue(3)),
                    Convert.ToInt32(reader2.GetValue(4)) != 0,
                    Convert.ToInt64(reader2.GetValue(5))
                ));
            }
        }

        if (commits == 0 && reveals == 0 && !foundAgg)
            return null;

        // V2 oracle revenue factor — needs the rank-451 estimated_points across the
        // whole epoch. Try aggregates first, fall back to computing from raw.
        var quorumScore = await GetOracleQuorumScoreAsync(epoch, hasRaw, ct);
        var oracleFactor = OracleRevenueFactor.ComputeFactor((ulong)Math.Max(0, points), quorumScore);

        return new OracleComputorProfileDto(
            epoch, computorIndex, commits, reveals, points,
            (uint)oracleFactor, (long)quorumScore,
            avgOffset, parts, hasRaw, totalQueries, queries);
    }

    /// <summary>
    /// Quorum score = rank-451 estimated_points (DESC sort). Needed for V2 oracle
    /// revenue factor. Returns 0 if fewer than 451 non-zero entries — matches the
    /// core's "all full" fallback.
    /// </summary>
    private async Task<ulong> GetOracleQuorumScoreAsync(uint epoch, bool hasRaw, CancellationToken ct)
    {
        // Try aggregates: OFFSET 450 (0-indexed) on DESC-sorted estimated_points.
        await using (var aggCmd = _connection.CreateCommand())
        {
            aggCmd.CommandText = $@"
                SELECT estimated_points
                FROM oracle_computor_summary FINAL
                WHERE epoch = {{epoch:UInt32}}
                ORDER BY estimated_points DESC
                LIMIT 1 OFFSET {OracleRevenueFactor.QuorumRank - 1}";
            AddParam(aggCmd, "epoch", epoch);
            var r = await aggCmd.ExecuteScalarAsync(ct);
            if (r != null && r != DBNull.Value)
                return (ulong)Math.Max(0, Convert.ToInt64(r));
        }

        if (!hasRaw) return 0;

        // Raw fallback: re-derive per-computor estimated_points and pick rank-451.
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            WITH per_query AS (
                SELECT
                    query_id,
                    if(countIf(event_type = 0) >= {OracleQuorum},
                       arrayElement(arraySort(groupArrayIf(tick_number, event_type = 0)), {OracleQuorum}),
                       0) AS quorum_cutoff_tick
                FROM oracle_query_events
                WHERE epoch = {{epoch:UInt32}}
                GROUP BY query_id
            ),
            per_computor AS (
                SELECT
                    e.computor_index,
                    countIf(e.event_type = 0 AND
                            (q.quorum_cutoff_tick = 0 OR e.tick_number <= q.quorum_cutoff_tick)) AS estimated_points
                FROM oracle_query_events e
                LEFT JOIN per_query AS q ON q.query_id = e.query_id
                WHERE e.epoch = {{epoch:UInt32}}
                GROUP BY e.computor_index
            )
            SELECT estimated_points
            FROM per_computor
            ORDER BY estimated_points DESC
            LIMIT 1 OFFSET {OracleRevenueFactor.QuorumRank - 1}";
        AddParam(cmd, "epoch", epoch);
        var r2 = await cmd.ExecuteScalarAsync(ct);
        if (r2 != null && r2 != DBNull.Value)
            return (ulong)Math.Max(0, Convert.ToInt64(r2));
        return 0;
    }

    // =====================================================
    // CONTRACT RESERVE HISTORY
    // =====================================================

    /// <summary>
    /// Read the contract's reserve (QU balance) history for the last N days.
    /// Snapshotted every ~10 min by ContractReserveSnapshotService in the analytics service.
    /// Returns an empty samples list if the address isn't a known contract or has no data yet.
    /// </summary>
    public async Task<ContractReserveHistoryDto> GetContractReserveHistoryAsync(
        string address, int days, CancellationToken ct = default)
    {
        var info = _labelService.GetAddressInfo(address);
        var samples = new List<ContractReserveSampleDto>();

        await using (var cmd = _connection.CreateCommand())
        {
            cmd.CommandText = @"
                SELECT timestamp, balance
                FROM contract_reserve_history
                WHERE address = {addr:String}
                  AND timestamp >= now() - INTERVAL {days:UInt32} DAY
                ORDER BY timestamp ASC";
            AddParam(cmd, "addr", address);
            AddParam(cmd, "days", (uint)days);

            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                samples.Add(new ContractReserveSampleDto(
                    reader.GetDateTime(0),
                    ToBigDecimal(reader.GetValue(1))
                ));
            }
        }

        decimal current = samples.Count > 0 ? samples[^1].Balance : 0;
        decimal burnRate = 0;
        double? runway = null;
        if (samples.Count >= 2)
        {
            var first = samples[0];
            var last = samples[^1];
            var windowDays = (last.Timestamp - first.Timestamp).TotalDays;
            if (windowDays > 0)
            {
                // Positive burn = reserve falling. Caller treats negative as growth.
                var delta = first.Balance - last.Balance;
                burnRate = (decimal)(delta / (decimal)windowDays);
                if (burnRate > 0 && current > 0)
                    runway = (double)(current / burnRate);
            }
        }

        return new ContractReserveHistoryDto(
            Address: address,
            ContractIndex: info?.ContractIndex,
            Label: info?.Label,
            DaysRequested: days,
            SampleCount: samples.Count,
            CurrentBalance: current,
            BurnRatePerDay: burnRate,
            EstimatedRunwayDays: runway,
            Samples: samples
        );
    }

    // =====================================================
    // TAX REPORT
    // =====================================================

    /// <summary>
    /// Builds a per-year tax report for a single address:
    ///   - opening balance at start of year (Jan 1 UTC)
    ///   - every QU transfer (log_type = 0) in/out during the year
    ///   - monthly buckets (Jan..Dec) with opening/closing balance and totals
    /// Transfers are capped at <paramref name="maxTransfers"/> rows per year
    /// (truncation flag set in the returned DTO when hit).
    /// </summary>
    public async Task<TaxReportDto> GetAddressTaxReportAsync(
        string address, int year, int maxTransfers = 20000, CancellationToken ct = default)
    {
        var periodStart = new DateTime(year, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        var periodEnd = new DateTime(year, 12, 31, 23, 59, 59, 999, DateTimeKind.Utc);

        // 0. Determine the epoch range for the year using the deterministic
        //    calendar (Wed 12 UTC + 7-day cadence). No dependency on
        //    epoch_meta.start_time or tick timestamps — both can be missing or
        //    wrong, and the symptom was empty months in the report. Each epoch
        //    is bucketed by its midpoint's month (a boundary epoch with most
        //    of its days in Jan goes into Jan, even if it started Dec 31).
        var (firstEpochInYear, lastEpochInYear) = EpochCalendar.EpochsForYear(year);
        var epochToMonth = new Dictionary<uint, int>();
        for (var ep = firstEpochInYear; ep <= lastEpochInYear; ep++)
            epochToMonth[ep] = EpochCalendar.GetEpochMidpoint(ep).Month;

        // 1. Opening balance at periodStart.
        //
        // Spectrum/balance_snapshots convention: a snapshot indexed at epoch N
        // is the authoritative ledger at the START of epoch N (= end of epoch
        // N-1), with tick_number = initialTick(N). So spectrum.215 = end-of-EP214.
        //
        // Strategy:
        //   anchorEpoch  = latest epoch N where start_time(N) <= periodStart and
        //                  a snapshot exists for this address.
        //   openingBalance = snapshot[anchorEpoch].balance
        //                  + sum of transfer deltas WHERE epoch >= anchorEpoch
        //                    AND timestamp < periodStart.
        //
        // Falls back to summing all logs from genesis when no snapshot exists
        // for the address.
        long openingBalance = 0;
        uint anchorEpoch = 0;
        bool usedSnapshot = false;

        await using (var anchorCmd = _connection.CreateCommand())
        {
            // Find the LATEST snapshot for this address whose epoch is at-or-before
            // the period boundary. Using `epoch <= ...` (not `= ...`) means we
            // gracefully use the most recent snapshot we have even if the one for
            // the year-start epoch wasn't imported or didn't include this address
            // (spectrum files only contain accounts with non-zero balance, so newly-
            // funded addresses may not have a row for every epoch).
            anchorCmd.CommandText = @"
                SELECT epoch, balance
                FROM balance_snapshots
                WHERE address = {address:String}
                  AND epoch <= COALESCE((
                    SELECT max(epoch) FROM epoch_meta FINAL
                    WHERE start_time > toDateTime64('2020-01-01 00:00:00', 3)
                      AND start_time <= {start:DateTime64(3)}
                  ), 0)
                ORDER BY epoch DESC
                LIMIT 1";
            AddParam(anchorCmd, "address", address);
            AddParam(anchorCmd, "start", periodStart);
            await using var r = await anchorCmd.ExecuteReaderAsync(ct);
            if (await r.ReadAsync(ct))
            {
                anchorEpoch = r.GetFieldValue<uint>(0);
                openingBalance = Convert.ToInt64(r.GetValue(1));
                usedSnapshot = true;
            }
        }

        if (usedSnapshot)
        {
            // Snapshot[anchorEpoch] = state at initialTick(anchorEpoch). Add any
            // transfer in epoch range [anchorEpoch .. firstEpochInYear - 1].
            // Filter by epoch (deterministic) — no timestamp dependency.
            await using var deltaCmd = _connection.CreateCommand();
            deltaCmd.CommandText = @"
                SELECT
                    sumIf(amount, dest_address = {address:String}) -
                    sumIf(amount, source_address = {address:String}) AS net
                FROM logs
                WHERE log_type = 0
                  AND epoch >= {anchorEpoch:UInt32}
                  AND epoch < {firstEpoch:UInt32}
                  AND (source_address = {address:String} OR dest_address = {address:String})";
            AddParam(deltaCmd, "address", address);
            AddParam(deltaCmd, "anchorEpoch", anchorEpoch);
            AddParam(deltaCmd, "firstEpoch", firstEpochInYear);
            var r = await deltaCmd.ExecuteScalarAsync(ct);
            if (r != null && r != DBNull.Value)
                openingBalance += Convert.ToInt64(r);
        }
        else
        {
            // Fallback: sum-from-genesis of every transfer involving this address.
            await using var openCmd = _connection.CreateCommand();
            openCmd.CommandText = @"
                SELECT
                    sumIf(amount, dest_address = {address:String}) -
                    sumIf(amount, source_address = {address:String}) AS net
                FROM logs
                WHERE log_type = 0
                  AND epoch < {firstEpoch:UInt32}
                  AND (source_address = {address:String} OR dest_address = {address:String})";
            AddParam(openCmd, "address", address);
            AddParam(openCmd, "firstEpoch", firstEpochInYear);
            var r = await openCmd.ExecuteScalarAsync(ct);
            if (r != null && r != DBNull.Value)
                openingBalance = Convert.ToInt64(r);
        }

        // 2. Pull every transfer for epochs that fall in the year.
        var transfers = new List<TaxReportTransferDto>(capacity: 1024);
        long inboundTotal = 0, outboundTotal = 0;
        int inboundCount = 0, outboundCount = 0;
        long running = openingBalance;
        bool truncated = false;

        await using (var cmd = _connection.CreateCommand())
        {
            cmd.CommandText = @"
                SELECT epoch, tick_number, timestamp, tx_hash, log_type,
                       source_address, dest_address, amount
                FROM logs
                WHERE log_type = 0
                  AND epoch BETWEEN {firstEpoch:UInt32} AND {lastEpoch:UInt32}
                  AND (source_address = {address:String} OR dest_address = {address:String})
                ORDER BY tick_number ASC, log_id ASC
                LIMIT {lim:UInt32}";
            AddParam(cmd, "address", address);
            AddParam(cmd, "firstEpoch", firstEpochInYear);
            AddParam(cmd, "lastEpoch", lastEpochInYear);
            AddParam(cmd, "lim", (uint)(maxTransfers + 1)); // +1 to detect truncation

            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                if (transfers.Count >= maxTransfers) { truncated = true; break; }

                var epoch = Convert.ToUInt32(reader["epoch"]);
                var tick = Convert.ToUInt64(reader["tick_number"]);
                var ts = Convert.ToDateTime(reader["timestamp"]);
                var txHash = reader["tx_hash"]?.ToString();
                var logType = Convert.ToByte(reader["log_type"]);
                var src = reader["source_address"]?.ToString() ?? "";
                var dst = reader["dest_address"]?.ToString() ?? "";
                var amount = Convert.ToInt64(reader["amount"]);

                string direction;
                string counterparty;
                if (dst == address)
                {
                    direction = "in";
                    counterparty = src;
                    running += amount;
                    inboundTotal += amount;
                    inboundCount++;
                }
                else
                {
                    direction = "out";
                    counterparty = dst;
                    running -= amount;
                    outboundTotal += amount;
                    outboundCount++;
                }

                var cpLabel = _labelService.GetAddressInfo(counterparty)?.Label;

                transfers.Add(new TaxReportTransferDto(
                    Timestamp: ts,
                    TickNumber: tick,
                    Epoch: epoch,
                    TxHash: txHash,
                    Direction: direction,
                    Counterparty: counterparty,
                    CounterpartyLabel: cpLabel,
                    Amount: amount,
                    RunningBalance: running,
                    LogType: logType,
                    LogTypeName: LogTypes.GetName(logType)
                ));
            }
        }

        var closingBalance = running;

        // 3. Bucket per month using the deterministic epoch-midpoint mapping.
        //    Every transfer's epoch maps to exactly one month; no dependency on
        //    log.timestamp (which can be sentinel/garbage in older rows).
        var monthBuckets = new List<TaxReportMonthDto>(12);
        int MonthFor(TaxReportTransferDto t) =>
            epochToMonth.TryGetValue(t.Epoch, out var m)
                ? m
                : EpochCalendar.GetEpochMidpoint(t.Epoch).Month;
        var byMonth = transfers
            .GroupBy(MonthFor)
            .ToDictionary(g => g.Key, g => g.ToList());

        long monthOpening = openingBalance;
        for (int m = 1; m <= 12; m++)
        {
            long mIn = 0, mOut = 0;
            int mInCount = 0, mOutCount = 0;
            if (byMonth.TryGetValue(m, out var monthList))
            {
                foreach (var t in monthList)
                {
                    if (t.Direction == "in") { mIn += t.Amount; mInCount++; }
                    else { mOut += t.Amount; mOutCount++; }
                }
            }

            var monthClosing = monthOpening + mIn - mOut;
            monthBuckets.Add(new TaxReportMonthDto(
                Month: m,
                MonthName: new DateTime(year, m, 1).ToString("MMMM",
                    System.Globalization.CultureInfo.InvariantCulture),
                OpeningBalance: monthOpening,
                ClosingBalance: monthClosing,
                TotalIn: mIn,
                TotalOut: mOut,
                InboundCount: mInCount,
                OutboundCount: mOutCount,
                NetCount: mInCount + mOutCount,
                NetChange: monthClosing - monthOpening
            ));
            monthOpening = monthClosing;
        }

        var addrInfo = _labelService.GetAddressInfo(address);

        return new TaxReportDto(
            Address: address,
            AddressLabel: addrInfo?.Label,
            Year: year,
            PeriodStart: periodStart,
            PeriodEnd: periodEnd,
            OpeningBalance: openingBalance,
            ClosingBalance: closingBalance,
            TotalIn: inboundTotal,
            TotalOut: outboundTotal,
            InboundCount: inboundCount,
            OutboundCount: outboundCount,
            TotalCount: transfers.Count,
            NetChange: closingBalance - openingBalance,
            Truncated: truncated,
            MaxTransfers: maxTransfers,
            Months: monthBuckets,
            Transfers: transfers
        );
    }

    // ==========================================================================
    // PROPOSALS (GQMPROP + CCF)
    // ==========================================================================

    private static string ContractName(int idx) => idx switch
    {
        6 => "GQMPROP",
        8 => "CCF",
        _ => $"contract#{idx}"
    };

    private static string ClassName(int cls) => cls switch
    {
        0x0000 => "GeneralOptions",
        0x0100 => "Transfer",
        0x0200 => "Variable",
        0x0300 => "MultiVariables",
        0x0400 => "TransferInEpoch",
        _ => $"class#0x{cls:X4}"
    };

    /// <summary>Epochs that have any proposal activity, newest first.</summary>
    public async Task<List<uint>> GetProposalEpochsAsync(CancellationToken ct = default)
    {
        var epochs = new List<uint>();
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"
            SELECT DISTINCT epoch FROM proposals
            ORDER BY epoch DESC LIMIT 200";
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
            epochs.Add(reader.GetFieldValue<uint>(0));
        return epochs;
    }

    /// <summary>
    /// Proposals in one epoch. `contractFilter` is 0 (both) or the contract index.
    /// Results include per-proposal tally: persisted from proposal_results when the
    /// epoch is closed; live-computed when it's the current/open epoch.
    /// </summary>
    public async Task<ProposalListDto> GetProposalsForEpochAsync(uint epoch, int contractFilter, CancellationToken ct = default)
    {
        var proposals = await LoadProposalsAsync(epoch, contractFilter, ct);
        var currentEpoch = await GetCurrentEpochScalarAsync(ct);
        var isClosed = currentEpoch > epoch;

        // Batch-load results for closed epoch; otherwise compute live tally per proposal.
        Dictionary<(int Contract, ulong Tick), ProposalResultDto>? persisted = null;
        if (isClosed)
            persisted = await LoadPersistedResultsAsync(epoch, contractFilter, ct);

        var addressLabels = _labelService;
        var ownership = await GetOwnershipMapAsync(epoch, ct);

        var items = new List<ProposalSummaryDto>(proposals.Count);
        foreach (var p in proposals)
        {
            ProposalResultDto? result = null;
            if (persisted != null && persisted.TryGetValue((p.ContractIndex, p.ProposalTick), out var r))
                result = r;
            else
                result = await ComputeLiveTallyAsync(epoch, p.ContractIndex, p.ProposalTick, ct);

            items.Add(BuildSummary(p, result, addressLabels, ownership));
        }
        return new ProposalListDto(epoch, items.Count, items);
    }

    /// <summary>Full detail: proposal metadata, votes, timeline buckets, owner matrix.</summary>
    public async Task<ProposalDetailDto?> GetProposalDetailAsync(uint epoch, int contractIndex, ulong proposalTick, CancellationToken ct = default)
    {
        var p = await LoadProposalByTickAsync(epoch, contractIndex, proposalTick, ct);
        if (p == null) return null;

        var addressLabels = _labelService;
        var ownership = await GetOwnershipMapAsync(epoch, ct);

        var currentEpoch = await GetCurrentEpochScalarAsync(ct);
        ProposalResultDto? result = null;
        if (currentEpoch > epoch)
        {
            var persisted = await LoadPersistedResultsAsync(epoch, contractIndex, ct);
            persisted.TryGetValue((contractIndex, proposalTick), out result);
        }
        result ??= await ComputeLiveTallyAsync(epoch, contractIndex, proposalTick, ct);

        var summary = BuildSummary(p, result, addressLabels, ownership);
        var votes = await LoadVotesAsync(epoch, contractIndex, proposalTick, ownership, ct);
        var timeline = BuildTimeline(votes);
        var matrix = BuildOwnerMatrix(votes, ownership, result?.OptionCounts?.Length ?? 2);

        return new ProposalDetailDto(summary, votes, timeline, matrix);
    }

    private record ProposalRow(
        uint Epoch, int ContractIndex, ulong ProposalTick, int ProposalIndex,
        int ProposalType, int ProposalClass, int OptionCount,
        string ProposerIdentity, string Url, DateTime ProposalTime, string TxHash,
        bool IsCancelled, int RevisionCount, ulong FirstTick, DateTime FirstTime,
        string TransferDestination, long[] TransferAmounts, int TransferInEpochTargetEpoch,
        ulong VariableId, long[] VariableValues,
        long VariableScalarMin, long VariableScalarMax, long VariableScalarProposed,
        bool IsSubscription, int SubscriptionWeeksPerPeriod,
        ulong SubscriptionAmountPerPeriod, long SubscriptionNumberOfPeriods, long SubscriptionStartEpoch
    );

    /// <summary>
    /// LIST view — dedupe by proposer using argMax(_, proposal_tick) so the
    /// latest SetProposal wins. RevisionCount = number of SetProposal txs from
    /// this proposer in this epoch (edits + eventual cancellation). FirstTick /
    /// FirstTime describe when the proposer originally submitted.
    /// </summary>
    private async Task<List<ProposalRow>> LoadProposalsAsync(uint epoch, int contractFilter, CancellationToken ct)
    {
        var list = new List<ProposalRow>();
        await using var cmd = _connection.CreateCommand();
        var where = new List<string> { "epoch = {epoch:UInt32}" };
        if (contractFilter > 0) where.Add("contract_index = {contract:UInt16}");
        // NB: every aggregate alias must be DISTINCT from the raw column name.
        // ClickHouse resolves SELECT-list aliases when parsing subsequent
        // expressions, so `argMax(proposal_time, proposal_tick) AS proposal_time`
        // becomes `argMax(argMax(...), proposal_tick)` on re-resolution →
        // ILLEGAL_AGGREGATION. We prefix every aggregate output with `l_` in the
        // inner subquery, then rename back to the original name in the outer
        // projection so the C# reader still finds the expected columns.
        cmd.CommandText = $@"
            SELECT epoch, contract_index, proposer_identity,
                   l_proposal_tick AS proposal_tick,
                   l_proposal_index AS proposal_index,
                   l_proposal_type AS proposal_type,
                   l_proposal_class AS proposal_class,
                   l_option_count AS option_count,
                   l_url AS url,
                   l_proposal_time AS proposal_time,
                   l_tx_hash AS tx_hash,
                   l_is_cancelled AS is_cancelled,
                   revision_count,
                   first_tick,
                   first_time,
                   l_transfer_destination AS transfer_destination,
                   l_transfer_amounts AS transfer_amounts,
                   l_transfer_in_epoch_target_epoch AS transfer_in_epoch_target_epoch,
                   l_variable_id AS variable_id,
                   l_variable_values AS variable_values,
                   l_variable_scalar_min AS variable_scalar_min,
                   l_variable_scalar_max AS variable_scalar_max,
                   l_variable_scalar_proposed AS variable_scalar_proposed,
                   l_is_subscription AS is_subscription,
                   l_subscription_weeks_per_period AS subscription_weeks_per_period,
                   l_subscription_amount_per_period AS subscription_amount_per_period,
                   l_subscription_number_of_periods AS subscription_number_of_periods,
                   l_subscription_start_epoch AS subscription_start_epoch
            FROM (
                SELECT epoch, contract_index, proposer_identity,
                       max(proposal_tick) AS l_proposal_tick,
                       argMax(proposal_index, proposal_tick) AS l_proposal_index,
                       argMax(proposal_type, proposal_tick) AS l_proposal_type,
                       argMax(proposal_class, proposal_tick) AS l_proposal_class,
                       argMax(option_count, proposal_tick) AS l_option_count,
                       argMax(url, proposal_tick) AS l_url,
                       argMax(proposal_time, proposal_tick) AS l_proposal_time,
                       argMax(tx_hash, proposal_tick) AS l_tx_hash,
                       argMax(is_cancelled, proposal_tick) AS l_is_cancelled,
                       count() AS revision_count,
                       min(proposal_tick) AS first_tick,
                       min(proposal_time) AS first_time,
                       argMax(transfer_destination, proposal_tick) AS l_transfer_destination,
                       argMax(transfer_amounts, proposal_tick) AS l_transfer_amounts,
                       argMax(transfer_in_epoch_target_epoch, proposal_tick) AS l_transfer_in_epoch_target_epoch,
                       argMax(variable_id, proposal_tick) AS l_variable_id,
                       argMax(variable_values, proposal_tick) AS l_variable_values,
                       argMax(variable_scalar_min, proposal_tick) AS l_variable_scalar_min,
                       argMax(variable_scalar_max, proposal_tick) AS l_variable_scalar_max,
                       argMax(variable_scalar_proposed, proposal_tick) AS l_variable_scalar_proposed,
                       argMax(is_subscription, proposal_tick) AS l_is_subscription,
                       argMax(subscription_weeks_per_period, proposal_tick) AS l_subscription_weeks_per_period,
                       argMax(subscription_amount_per_period, proposal_tick) AS l_subscription_amount_per_period,
                       argMax(subscription_number_of_periods, proposal_tick) AS l_subscription_number_of_periods,
                       argMax(subscription_start_epoch, proposal_tick) AS l_subscription_start_epoch
                FROM proposals FINAL
                WHERE {string.Join(" AND ", where)}
                GROUP BY epoch, contract_index, proposer_identity
            )
            ORDER BY proposal_tick ASC";
        AddParam(cmd, "epoch", epoch);
        if (contractFilter > 0) AddParam(cmd, "contract", (ushort)contractFilter);
        return await ReadProposalsAsync(cmd, ct);
    }

    /// <summary>
    /// DETAIL view — one specific SetProposal by proposal_tick. Does NOT dedupe
    /// (that would collapse an old revision into the latest, which is not what
    /// a permalink to a specific tick should do). RevisionCount is computed
    /// against the same-epoch/contract/proposer siblings so the detail page can
    /// still show "revision 2 of 4".
    /// </summary>
    private async Task<ProposalRow?> LoadProposalByTickAsync(uint epoch, int contractIndex, ulong proposalTick, CancellationToken ct)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"
            WITH p AS (
                SELECT * FROM proposals FINAL
                WHERE epoch = {epoch:UInt32}
                  AND contract_index = {contract:UInt16}
                  AND proposal_tick = {tick:UInt64}
                LIMIT 1
            ),
            siblings AS (
                SELECT count() AS revision_count,
                       min(proposal_tick) AS first_tick,
                       min(proposal_time) AS first_time
                FROM proposals FINAL
                WHERE (epoch, contract_index, proposer_identity) IN
                      (SELECT epoch, contract_index, proposer_identity FROM p)
            )
            SELECT p.epoch, p.contract_index, p.proposal_tick, p.proposal_index,
                   p.proposal_type, p.proposal_class, p.option_count,
                   p.proposer_identity, p.url, p.proposal_time, p.tx_hash,
                   p.is_cancelled,
                   siblings.revision_count, siblings.first_tick, siblings.first_time,
                   p.transfer_destination, p.transfer_amounts, p.transfer_in_epoch_target_epoch,
                   p.variable_id, p.variable_values,
                   p.variable_scalar_min, p.variable_scalar_max, p.variable_scalar_proposed,
                   p.is_subscription, p.subscription_weeks_per_period,
                   p.subscription_amount_per_period, p.subscription_number_of_periods,
                   p.subscription_start_epoch
            FROM p, siblings";
        AddParam(cmd, "epoch", epoch);
        AddParam(cmd, "contract", (ushort)contractIndex);
        AddParam(cmd, "tick", proposalTick);
        var rows = await ReadProposalsAsync(cmd, ct);
        return rows.FirstOrDefault();
    }

    private static async Task<List<ProposalRow>> ReadProposalsAsync(System.Data.Common.DbCommand cmd, CancellationToken ct)
    {
        var list = new List<ProposalRow>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        // Both queries above project the same column order:
        //   epoch, contract_index, proposal_tick, proposal_index,
        //   proposal_type, proposal_class, option_count,
        //   proposer_identity (LIST puts this in GROUP BY; DETAIL selects it),
        //   url, proposal_time, tx_hash,
        //   is_cancelled, revision_count, first_tick, first_time,
        //   transfer_destination, transfer_amounts, transfer_in_epoch_target_epoch,
        //   variable_id, variable_values,
        //   variable_scalar_min, variable_scalar_max, variable_scalar_proposed,
        //   is_subscription, subscription_weeks_per_period,
        //   subscription_amount_per_period, subscription_number_of_periods,
        //   subscription_start_epoch
        // But the LIST query groups by proposer_identity, so its projection order is:
        //   epoch, contract_index, proposer_identity, proposal_tick, ...
        // We fix that by reading columns positionally per-query type below —
        // both entrypoints call this helper with matching argument order via
        // an explicit column list in a moment. For now: read by field name
        // to sidestep any ordering mismatch.
        var idxMap = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
        for (int i = 0; i < reader.FieldCount; i++) idxMap[reader.GetName(i)] = i;

        int Col(string name) => idxMap[name];

        while (await reader.ReadAsync(ct))
        {
            list.Add(new ProposalRow(
                Epoch: reader.GetFieldValue<uint>(Col("epoch")),
                ContractIndex: reader.GetFieldValue<ushort>(Col("contract_index")),
                ProposalTick: reader.GetFieldValue<ulong>(Col("proposal_tick")),
                ProposalIndex: reader.GetFieldValue<ushort>(Col("proposal_index")),
                ProposalType: reader.GetFieldValue<ushort>(Col("proposal_type")),
                ProposalClass: reader.GetFieldValue<ushort>(Col("proposal_class")),
                OptionCount: reader.GetFieldValue<byte>(Col("option_count")),
                ProposerIdentity: reader.GetString(Col("proposer_identity")),
                Url: reader.GetString(Col("url")),
                ProposalTime: reader.GetDateTime(Col("proposal_time")),
                TxHash: reader.GetString(Col("tx_hash")),
                IsCancelled: reader.GetFieldValue<byte>(Col("is_cancelled")) != 0,
                RevisionCount: (int)reader.GetFieldValue<ulong>(Col("revision_count")),
                FirstTick: reader.GetFieldValue<ulong>(Col("first_tick")),
                FirstTime: reader.GetDateTime(Col("first_time")),
                TransferDestination: reader.GetString(Col("transfer_destination")),
                TransferAmounts: ReadLongArray(reader.GetValue(Col("transfer_amounts"))),
                TransferInEpochTargetEpoch: reader.GetFieldValue<ushort>(Col("transfer_in_epoch_target_epoch")),
                VariableId: reader.GetFieldValue<ulong>(Col("variable_id")),
                VariableValues: ReadLongArray(reader.GetValue(Col("variable_values"))),
                VariableScalarMin: reader.GetFieldValue<long>(Col("variable_scalar_min")),
                VariableScalarMax: reader.GetFieldValue<long>(Col("variable_scalar_max")),
                VariableScalarProposed: reader.GetFieldValue<long>(Col("variable_scalar_proposed")),
                IsSubscription: reader.GetFieldValue<byte>(Col("is_subscription")) != 0,
                SubscriptionWeeksPerPeriod: reader.GetFieldValue<byte>(Col("subscription_weeks_per_period")),
                SubscriptionAmountPerPeriod: reader.GetFieldValue<ulong>(Col("subscription_amount_per_period")),
                SubscriptionNumberOfPeriods: reader.GetFieldValue<uint>(Col("subscription_number_of_periods")),
                SubscriptionStartEpoch: reader.GetFieldValue<uint>(Col("subscription_start_epoch"))
            ));
        }
        return list;
    }

    private static long[] ReadLongArray(object v)
    {
        if (v is long[] arr) return arr;
        if (v is IEnumerable<object> seq) return seq.Select(Convert.ToInt64).ToArray();
        return [];
    }

    private async Task<Dictionary<(int, ulong), ProposalResultDto>> LoadPersistedResultsAsync(uint epoch, int contractFilter, CancellationToken ct)
    {
        var map = new Dictionary<(int, ulong), ProposalResultDto>();
        await using var cmd = _connection.CreateCommand();
        var where = new List<string> { "epoch = {epoch:UInt32}" };
        if (contractFilter > 0) where.Add("contract_index = {contract:UInt16}");
        cmd.CommandText = $@"
            SELECT contract_index, proposal_tick,
                   total_authorized, total_casted, option_counts,
                   yes_count, no_count, winning_option,
                   threshold_met, is_committed,
                   transfer_verified, transfer_verification_tx
            FROM proposal_results FINAL
            WHERE {string.Join(" AND ", where)}";
        AddParam(cmd, "epoch", epoch);
        if (contractFilter > 0) AddParam(cmd, "contract", (ushort)contractFilter);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var contract = reader.GetFieldValue<ushort>(0);
            var tick = reader.GetFieldValue<ulong>(1);
            var winning = reader.GetFieldValue<byte>(7);
            map[(contract, tick)] = new ProposalResultDto(
                TotalAuthorized: reader.GetFieldValue<uint>(2),
                TotalCasted: reader.GetFieldValue<uint>(3),
                OptionCounts: ReadUIntArrayAsLong(reader.GetValue(4)),
                YesCount: reader.GetFieldValue<uint>(5),
                NoCount: reader.GetFieldValue<uint>(6),
                WinningOption: winning == 0xff ? null : winning,
                ThresholdMet: reader.GetFieldValue<byte>(8) != 0,
                IsCommitted: reader.GetFieldValue<byte>(9) != 0,
                TransferVerified: reader.GetFieldValue<byte>(10) != 0,
                TransferVerificationTx: reader.GetString(11) is var t && string.IsNullOrEmpty(t) ? null : t,
                IsLiveTally: false
            );
        }
        return map;
    }

    private static long[] ReadUIntArrayAsLong(object v)
    {
        if (v is uint[] u) return u.Select(x => (long)x).ToArray();
        if (v is IEnumerable<object> seq) return seq.Select(Convert.ToInt64).ToArray();
        return [];
    }

    /// <summary>Compute a tally on the fly from proposal_votes — used for the current (open) epoch.</summary>
    private async Task<ProposalResultDto> ComputeLiveTallyAsync(uint epoch, int contractIndex, ulong proposalTick, CancellationToken ct)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"
            WITH latest AS (
                SELECT voter_identity,
                       argMax(option, tick_number) AS option,
                       argMax(is_withdraw, tick_number) AS is_withdraw
                FROM proposal_votes
                WHERE epoch = {epoch:UInt32}
                  AND contract_index = {contract:UInt16}
                  AND proposal_tick = {tick:UInt64}
                GROUP BY voter_identity
            )
            SELECT option, is_withdraw FROM latest";
        AddParam(cmd, "epoch", epoch);
        AddParam(cmd, "contract", (ushort)contractIndex);
        AddParam(cmd, "tick", proposalTick);

        var counts = new Dictionary<int, int>();
        int totalCasted = 0;
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var isWithdraw = reader.GetFieldValue<byte>(1) != 0;
            if (isWithdraw) continue;
            var opt = reader.GetFieldValue<byte>(0);
            counts[opt] = counts.GetValueOrDefault(opt) + 1;
            totalCasted++;
        }

        var maxOpt = counts.Count > 0 ? counts.Keys.Max() : -1;
        var optArr = new long[maxOpt + 1];
        for (int i = 0; i <= maxOpt; i++) optArr[i] = counts.GetValueOrDefault(i);

        int? winning = null;
        int winningCount = 0;
        for (int i = 0; i < optArr.Length; i++)
            if (optArr[i] > winningCount) { winningCount = (int)optArr[i]; winning = i; }

        // C++ proposal thresholds — sourced from QubicConstants to stay in sync
        // with core if either 676 (NumberOfComputors) or 451 (Quorum) is ever
        // bumped. MajorityHalf = Quorum / 2 = 225 (proposal contract requires
        // strictly greater than half of quorum to commit).
        const int MajorityHalf = QubicConstants.Quorum / 2;
        var thresholdMet = totalCasted >= QubicConstants.Quorum;
        var yes = optArr.ElementAtOrDefault(1);
        var no = optArr.ElementAtOrDefault(0);

        bool isCommitted;
        if (contractIndex == 8)
            isCommitted = thresholdMet && yes >= no && yes > MajorityHalf;
        else
            isCommitted = thresholdMet && winning is > 0 && winningCount > MajorityHalf;

        return new ProposalResultDto(
            TotalAuthorized: QubicConstants.NumberOfComputors,
            TotalCasted: totalCasted,
            OptionCounts: optArr,
            YesCount: yes,
            NoCount: no,
            WinningOption: winning,
            ThresholdMet: thresholdMet,
            IsCommitted: isCommitted,
            TransferVerified: false,
            TransferVerificationTx: null,
            IsLiveTally: true
        );
    }

    private async Task<List<ProposalVoteDto>> LoadVotesAsync(uint epoch, int contractIndex, ulong proposalTick,
        Dictionary<string, string> ownership, CancellationToken ct)
    {
        var list = new List<ProposalVoteDto>();
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"
            SELECT voter_identity, computor_index, tick_number, timestamp,
                   vote_value, is_withdraw, option, tx_hash
            FROM proposal_votes
            WHERE epoch = {epoch:UInt32}
              AND contract_index = {contract:UInt16}
              AND proposal_tick = {tick:UInt64}
            ORDER BY tick_number ASC, voter_identity ASC";
        AddParam(cmd, "epoch", epoch);
        AddParam(cmd, "contract", (ushort)contractIndex);
        AddParam(cmd, "tick", proposalTick);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var voter = reader.GetString(0);
            int? computorIndex = reader.IsDBNull(1) ? null : reader.GetFieldValue<ushort>(1);
            ownership.TryGetValue(voter, out var owner);
            list.Add(new ProposalVoteDto(
                VoterIdentity: voter,
                ComputorIndex: computorIndex,
                Owner: owner,
                TickNumber: reader.GetFieldValue<ulong>(2),
                Timestamp: reader.GetDateTime(3),
                VoteValue: reader.GetFieldValue<long>(4),
                IsWithdraw: reader.GetFieldValue<byte>(5) != 0,
                Option: reader.GetFieldValue<byte>(6),
                TxHash: reader.GetString(7)
            ));
        }
        return list;
    }

    /// <summary>Latest-vote-per-voter bucketed to the hour; option counts per bucket.</summary>
    private static List<ProposalVoteTimeBucketDto> BuildTimeline(List<ProposalVoteDto> votes)
    {
        // Latest vote per voter
        var latest = votes
            .GroupBy(v => v.VoterIdentity)
            .Select(g => g.OrderByDescending(v => v.TickNumber).First())
            .Where(v => !v.IsWithdraw)
            .ToList();
        var maxOpt = latest.Count > 0 ? latest.Max(v => v.Option) : 0;
        return latest
            .GroupBy(v => new DateTime(v.Timestamp.Year, v.Timestamp.Month, v.Timestamp.Day, v.Timestamp.Hour, 0, 0, DateTimeKind.Utc))
            .OrderBy(g => g.Key)
            .Select(g =>
            {
                var arr = new int[maxOpt + 1];
                foreach (var v in g) arr[v.Option]++;
                return new ProposalVoteTimeBucketDto(g.Key, g.Count(), arr);
            })
            .ToList();
    }

    private static ProposalOwnerMatrixDto BuildOwnerMatrix(List<ProposalVoteDto> votes, Dictionary<string, string> ownership, int optionCount)
    {
        // "Latest per voter" then bucket by owner. Voters with no owner label
        // get grouped as their identity — otherwise anonymous computors would
        // all merge into an unhelpful "" row.
        var latest = votes
            .GroupBy(v => v.VoterIdentity)
            .Select(g => g.OrderByDescending(v => v.TickNumber).First())
            .ToList();

        // Total voter roster per owner (over the epoch) = distinct voters that appeared at all
        var byOwner = latest
            .GroupBy(v => v.Owner ?? v.VoterIdentity)
            .Select(g =>
            {
                var arr = new int[Math.Max(2, optionCount)];
                int withdrawn = 0;
                foreach (var v in g)
                {
                    if (v.IsWithdraw) withdrawn++;
                    else if (v.Option < arr.Length) arr[v.Option]++;
                }
                return new ProposalOwnerMatrixCellDto(
                    Owner: g.Key,
                    ComputorCount: g.Count(),
                    OptionCounts: arr,
                    NotVoted: 0, // we only see voters, not the roster; kept for future
                    Withdrawn: withdrawn
                );
            })
            .OrderByDescending(r => r.OptionCounts.Sum() + r.Withdrawn)
            .ToList();

        return new ProposalOwnerMatrixDto(byOwner, Math.Max(2, optionCount));
    }

    private ProposalSummaryDto BuildSummary(ProposalRow p, ProposalResultDto? result,
        AddressLabelService labels, Dictionary<string, string> ownership)
    {
        ownership.TryGetValue(p.ProposerIdentity, out var proposerOwner);
        string? destLabel = null;
        if (!string.IsNullOrEmpty(p.TransferDestination))
            destLabel = labels.GetLabel(p.TransferDestination);
        return new ProposalSummaryDto(
            Epoch: p.Epoch,
            ContractIndex: p.ContractIndex,
            ContractName: ContractName(p.ContractIndex),
            ProposalTick: p.ProposalTick,
            ProposalIndex: p.ProposalIndex == 0xffff ? -1 : p.ProposalIndex,
            ProposalType: p.ProposalType,
            ProposalClass: p.ProposalClass,
            ProposalClassName: ClassName(p.ProposalClass),
            OptionCount: p.OptionCount,
            ProposerIdentity: p.ProposerIdentity,
            ProposerOwner: proposerOwner,
            Url: p.Url,
            ProposalTime: p.ProposalTime,
            TxHash: p.TxHash,
            IsCancelled: p.IsCancelled,
            RevisionCount: p.RevisionCount,
            FirstProposalTick: p.FirstTick,
            FirstProposalTime: p.FirstTime,
            TransferDestination: string.IsNullOrEmpty(p.TransferDestination) ? null : p.TransferDestination,
            TransferDestinationLabel: destLabel,
            TransferAmounts: p.TransferAmounts,
            TransferInEpochTargetEpoch: p.TransferInEpochTargetEpoch,
            VariableId: p.VariableId,
            VariableValues: p.VariableValues,
            VariableScalarMin: p.VariableScalarMin,
            VariableScalarMax: p.VariableScalarMax,
            VariableScalarProposed: p.VariableScalarProposed,
            IsSubscription: p.IsSubscription,
            SubscriptionWeeksPerPeriod: p.SubscriptionWeeksPerPeriod,
            SubscriptionAmountPerPeriod: p.SubscriptionAmountPerPeriod,
            SubscriptionNumberOfPeriods: p.SubscriptionNumberOfPeriods,
            SubscriptionStartEpoch: p.SubscriptionStartEpoch,
            Result: result
        );
    }

    private async Task<uint> GetCurrentEpochScalarAsync(CancellationToken ct)
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = "SELECT max(epoch) FROM ticks";
        var r = await cmd.ExecuteScalarAsync(ct);
        return r == null || r == DBNull.Value ? 0u : Convert.ToUInt32(r);
    }
}
