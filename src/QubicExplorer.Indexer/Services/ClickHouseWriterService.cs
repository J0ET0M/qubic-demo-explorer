using System.Data;
using System.IO;
using System.Net.Http;
using System.Net.Sockets;
using ClickHouse.Client;
using ClickHouse.Client.ADO;
using ClickHouse.Client.Copy;
using Microsoft.Extensions.Options;
using QubicExplorer.Shared.Configuration;
using IndexerOptions = QubicExplorer.Indexer.Configuration.IndexerOptions;
using QubicExplorer.Indexer.Models;
using QubicExplorer.Shared;
using QubicExplorer.Shared.Models;

namespace QubicExplorer.Indexer.Services;

public class ClickHouseWriterService : IDisposable
{
    private readonly ILogger<ClickHouseWriterService> _logger;
    private readonly ClickHouseOptions _options;
    private readonly IndexerOptions _indexerOptions;
    private ClickHouseConnection? _connection;
    private bool _disposed;

    private readonly List<Tick> _tickBatch = new();
    private readonly List<Transaction> _transactionBatch = new();
    private readonly List<Log> _logBatch = new();

    // EP≥241 prediction-phase events — parsed off the generic log stream (CustomMessage,
    // log type 255) and flushed to their own tables alongside the generic logs.  See
    // PredictionLogParser for the body shape and docker/clickhouse/migrate_add_prediction_phase.sql
    // for the ClickHouse schema.
    private readonly List<PredictionLogParser.SwitchRow> _predictionSwitchBatch = new();
    private readonly List<PredictionLogParser.AnswerRow> _predictionAnswerBatch = new();
    private readonly List<PredictionLogParser.ResultRow> _predictionResultBatch = new();
    private readonly SemaphoreSlim _batchLock = new(1, 1);
    private DateTime _lastFlush = DateTime.UtcNow;

    public ClickHouseWriterService(
        ILogger<ClickHouseWriterService> logger,
        IOptions<ClickHouseOptions> options,
        IOptions<IndexerOptions> indexerOptions)
    {
        _logger = logger;
        _options = options.Value;
        _indexerOptions = indexerOptions.Value;
    }

    public async Task InitializeAsync(CancellationToken cancellationToken)
    {
        // First connect without a database to ensure the database and schema exist
        await EnsureSchemaAsync(cancellationToken);

        // Now connect with the database specified
        _connection = new ClickHouseConnection(_options.ConnectionString);
        await _connection.OpenAsync(cancellationToken);
        _logger.LogInformation("Connected to ClickHouse at {Host}:{Port}/{Database}",
            _options.Host, _options.Port, _options.Database);
    }

    /// <summary>
    /// Ensure the ClickHouse connection is open. Handles connection-reset / idle-drop
    /// scenarios by disposing the dead connection and creating a fresh one. Without
    /// this, every retry after a server-side reset would reuse the dead socket and
    /// fail with "Connection reset by peer" forever.
    /// </summary>
    private async Task EnsureConnectionOpenAsync(CancellationToken cancellationToken)
    {
        if (_connection != null && _connection.State == ConnectionState.Open)
            return;

        if (_connection != null)
        {
            try { await _connection.CloseAsync(); } catch { }
            try { _connection.Dispose(); } catch { }
        }

        _logger.LogWarning("Reopening ClickHouse connection (was {State})",
            _connection?.State.ToString() ?? "null");
        _connection = new ClickHouseConnection(_options.ConnectionString);
        await _connection.OpenAsync(cancellationToken);
        _logger.LogInformation("ClickHouse connection reopened");
    }

    /// <summary>
    /// Force reconnect on next call to EnsureConnectionOpenAsync. Use after a
    /// transport error (HttpRequestException / SocketException) — the connection
    /// may still report Open while the underlying socket is dead.
    /// </summary>
    private void InvalidateConnection()
    {
        if (_connection == null) return;
        try { _connection.Close(); } catch { }
        try { _connection.Dispose(); } catch { }
        _connection = null;
    }

    private async Task EnsureSchemaAsync(CancellationToken cancellationToken)
    {
        using var serverConnection = new ClickHouseConnection(_options.ServerConnectionString);
        await serverConnection.OpenAsync(cancellationToken);

        // Create database
        await using (var cmd = serverConnection.CreateCommand())
        {
            cmd.CommandText = ClickHouseSchema.CreateDatabase;
            await cmd.ExecuteNonQueryAsync(cancellationToken);
        }

        _logger.LogInformation("Ensured database '{Database}' exists", _options.Database);

        // Create tables, views, and indexes
        var statements = ClickHouseSchema.GetSchemaStatements();
        foreach (var sql in statements)
        {
            await using var cmd = serverConnection.CreateCommand();
            cmd.CommandText = sql;
            await cmd.ExecuteNonQueryAsync(cancellationToken);
        }

        _logger.LogInformation("Schema initialization complete ({Count} statements)", statements.Count);
    }

    public async Task<long?> GetLastIndexedTickAsync(CancellationToken cancellationToken)
    {
        if (_connection == null) throw new InvalidOperationException("Not initialized");

        // Primary: check indexer_state for last_tick
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = "SELECT value FROM indexer_state FINAL WHERE key = 'last_tick'";

        var result = await cmd.ExecuteScalarAsync(cancellationToken);
        if (result != null && result != DBNull.Value)
        {
            return long.Parse(result.ToString()!);
        }

        // Fallback: if indexer_state has no entry, check actual ticks table
        // This prevents re-indexing from tick 0 after a crash before first flush
        await using var fallbackCmd = _connection.CreateCommand();
        fallbackCmd.CommandText = "SELECT max(tick_number) FROM ticks";

        var fallbackResult = await fallbackCmd.ExecuteScalarAsync(cancellationToken);
        if (fallbackResult != null && fallbackResult != DBNull.Value)
        {
            var maxTick = Convert.ToInt64(fallbackResult);
            if (maxTick > 0)
            {
                _logger.LogWarning(
                    "indexer_state had no last_tick entry, but ticks table has data up to tick {MaxTick}. " +
                    "Using ticks table as fallback to avoid re-indexing from scratch.",
                    maxTick);
                return maxTick;
            }
        }

        return null;
    }

    public async Task WriteTickDataAsync(TickStreamData data, CancellationToken cancellationToken)
    {
        await _batchLock.WaitAsync(cancellationToken);
        try
        {
            var timestamp = ParseTimestamp(data.Timestamp);

            // Derive epoch from tick data or from first log if tick-level epoch is 0
            var epoch = data.Epoch;
            if (epoch == 0 && data.Logs?.Count > 0)
            {
                epoch = data.Logs[0].Epoch;
            }

            // Add tick to batch
            _tickBatch.Add(new Tick
            {
                TickNumber = data.Tick,
                Epoch = epoch,
                Timestamp = timestamp,
                TxCount = data.TxCountTotal,
                TxCountFiltered = data.TxCountFiltered,
                IsEmpty = data.HasNoTickData || data.IsSkipped,
                LogCount = data.LogCountTotal,
                LogCountFiltered = data.LogCountFiltered,
                CreatedAt = DateTime.UtcNow
            });

            // Add transactions to batch
            if (data.Transactions != null)
            {
                foreach (var tx in data.Transactions)
                {
                    _transactionBatch.Add(new Transaction
                    {
                        Hash = tx.Hash,
                        TickNumber = data.Tick,
                        Epoch = epoch,
                        FromAddress = tx.From,
                        ToAddress = tx.To,
                        Amount = tx.Amount,
                        InputType = tx.InputType,
                        InputData = tx.InputData,
                        // tx.Executed is nullable (Bob 1.4.0 tri-state) but pending
                        // is already filtered upstream — default false is defensive.
                        Executed = tx.Executed ?? false,
                        LogIdFrom = tx.LogIdFrom,
                        LogIdLength = tx.LogIdLength,
                        Timestamp = timestamp,
                        CreatedAt = DateTime.UtcNow
                    });
                }
            }

            // Add logs to batch
            if (data.Logs != null)
            {
                // Build lookup for parent transaction InputType
                var txInputTypes = data.Transactions?
                    .ToDictionary(tx => tx.Hash, tx => tx.InputType)
                    ?? new Dictionary<string, ushort>();

                foreach (var log in data.Logs)
                {
                    // Look up InputType from parent transaction
                    var inputType = log.TxHash != null && txInputTypes.TryGetValue(log.TxHash, out var it)
                        ? it
                        : (ushort)0;

                    // EP≥241 prediction-phase events: core emits PRED_SWI / PRED_ANS / PRED_RES
                    // as CustomMessage logs.  PredictionLogParser.TryParse yields a typed row
                    // for each; route them into their own tables (qubic.prediction_switch /
                    // _answers / _results — see docker/clickhouse/migrate_add_prediction_phase.sql)
                    // instead of a raw dump in qubic.logs, so the accuracy leaderboard rollup
                    // doesn't have to parse JSON on every refresh.  Parser returns null for
                    // non-prediction custom messages; the row then falls through to the generic
                    // logs batch below.  Writes to the typed tables are additive to the generic
                    // logs batch — a reader that still wants the raw body can find it there.
                    if (log.LogType == QubicExplorer.Indexer.Models.BobLogTypes.CustomMessage)
                    {
                        var predictionRow = PredictionLogParser.TryParse(log, data.Tick, timestamp);
                        switch (predictionRow)
                        {
                            case PredictionLogParser.SwitchRow sw:
                                _predictionSwitchBatch.Add(sw);
                                break;
                            case PredictionLogParser.AnswerRow ans:
                                _predictionAnswerBatch.Add(ans);
                                break;
                            case PredictionLogParser.ResultRow res:
                                _predictionResultBatch.Add(res);
                                break;
                        }
                    }

                    _logBatch.Add(new Log
                    {
                        TickNumber = data.Tick,
                        Epoch = log.Epoch,
                        LogId = log.LogId,
                        LogType = log.LogType,
                        TxHash = log.TxHash,
                        InputType = inputType,
                        // Use helper methods that handle dynamic body based on log type
                        SourceAddress = log.GetSourceAddress(),
                        DestAddress = log.GetDestAddress(),
                        Amount = log.GetAmount(),
                        AssetName = log.GetAssetName(),
                        RawData = log.GetRawBodyJson(),
                        Timestamp = !string.IsNullOrEmpty(log.Timestamp) ? ParseTimestamp(log.Timestamp) : timestamp,
                        CreatedAt = DateTime.UtcNow
                    });
                }
            }

            // Check if we should flush
            var shouldFlush = _tickBatch.Count >= _indexerOptions.BatchSize ||
                              (DateTime.UtcNow - _lastFlush).TotalMilliseconds >= _indexerOptions.FlushIntervalMs;

            if (shouldFlush)
            {
                await FlushBatchesAsync(cancellationToken);
            }
        }
        finally
        {
            _batchLock.Release();
        }
    }

    public async Task FlushBatchesAsync(CancellationToken cancellationToken)
    {
        if (_connection == null) throw new InvalidOperationException("Not initialized");

        if (_tickBatch.Count == 0 && _transactionBatch.Count == 0 && _logBatch.Count == 0)
            return;

        var tickCount = _tickBatch.Count;
        var txCount = _transactionBatch.Count;
        var logCount = _logBatch.Count;
        var lastTick = _tickBatch.LastOrDefault()?.TickNumber ?? 0;

        const int maxRetries = 3;

        for (var attempt = 1; attempt <= maxRetries; attempt++)
        {
            // Reconnect if the connection isn't open (Bob server restart, idle drop, etc.)
            await EnsureConnectionOpenAsync(cancellationToken);

            try
            {
                // Insert ticks
                if (_tickBatch.Count > 0)
                {
                    using var bulkCopy = new ClickHouseBulkCopy(_connection!)
                    {
                        DestinationTableName = "ticks",
                        BatchSize = _tickBatch.Count
                    };

                    await bulkCopy.InitAsync();
                    await bulkCopy.WriteToServerAsync(CreateTickDataReader(_tickBatch), cancellationToken);
                }

                // Insert transactions
                if (_transactionBatch.Count > 0)
                {
                    using var bulkCopy = new ClickHouseBulkCopy(_connection!)
                    {
                        DestinationTableName = "transactions",
                        BatchSize = _transactionBatch.Count
                    };

                    await bulkCopy.InitAsync();
                    await bulkCopy.WriteToServerAsync(CreateTransactionDataReader(_transactionBatch), cancellationToken);
                }

                // Insert logs
                if (_logBatch.Count > 0)
                {
                    using var bulkCopy = new ClickHouseBulkCopy(_connection!)
                    {
                        DestinationTableName = "logs",
                        BatchSize = _logBatch.Count,
                        // Explicit column names to handle schema migrations where column order may differ
                        ColumnNames = new[]
                        {
                            "tick_number", "epoch", "log_id", "log_type", "tx_hash", "input_type",
                            "source_address", "dest_address", "amount", "asset_name", "raw_data",
                            "timestamp", "created_at"
                        }
                    };

                    await bulkCopy.InitAsync();
                    await bulkCopy.WriteToServerAsync(CreateLogDataReader(_logBatch), cancellationToken);
                }

                // EP≥241 prediction-phase events — flush alongside the generic logs.  Volumes
                // are small (one PRED_SWI per epoch; up to 676 PRED_ANS per hour-close; one
                // PRED_RES per hour), so parameterised INSERTs are fine — no bulk-copy ceremony
                // for ≤700 rows per flush.
                if (_predictionSwitchBatch.Count > 0 || _predictionAnswerBatch.Count > 0 || _predictionResultBatch.Count > 0)
                {
                    await FlushPredictionBatchesAsync(cancellationToken);
                }

                // Update last indexed tick (only if we actually have tick data)
                if (lastTick > 0)
                {
                    await UpdateLastTickAsync(lastTick, cancellationToken);
                }

                _logger.LogDebug(
                    "Flushed batch: {TickCount} ticks, {TxCount} transactions, {LogCount} logs (last tick: {LastTick})",
                    tickCount, txCount, logCount, lastTick);

                // Clear batches
                _tickBatch.Clear();
                _transactionBatch.Clear();
                _logBatch.Clear();
                _predictionSwitchBatch.Clear();
                _predictionAnswerBatch.Clear();
                _predictionResultBatch.Clear();
                _lastFlush = DateTime.UtcNow;

                return; // Success - exit the retry loop
            }
            catch (Exception ex) when (attempt < maxRetries || IsClickHouseOverloaded(ex))
            {
                // Transport errors (Connection reset, Broken pipe) leave the connection
                // in a bad state even if .State == Open. Drop it so the next attempt
                // creates a fresh one.
                if (IsTransportError(ex))
                {
                    InvalidateConnection();
                }

                // CANNOT_SCHEDULE_TASK (CH thread-pool exhaustion) is not fixable
                // by giving up — throwing here would kill IndexerWorker and stop
                // the whole ingest pipeline. Keep waiting on that specific error
                // (long back-off so we don't add to the pressure), but still stop
                // after `maxRetries` for everything else.
                TimeSpan delay;
                if (IsClickHouseOverloaded(ex))
                {
                    delay = TimeSpan.FromSeconds(Math.Min(300, 30 * attempt)); // 30s, 60s, 90s… capped at 5min
                    _logger.LogWarning(
                        "ClickHouse overloaded (CANNOT_SCHEDULE_TASK) flushing batches — attempt {Attempt}, waiting {Delay}s and holding batch in memory",
                        attempt, delay.TotalSeconds);
                }
                else
                {
                    delay = TimeSpan.FromSeconds(Math.Pow(2, attempt)); // 2s, 4s, 8s
                    _logger.LogWarning(ex,
                        "Failed to flush batches (attempt {Attempt}/{MaxRetries}), retrying in {Delay}s...",
                        attempt, maxRetries, delay.TotalSeconds);
                }
                await Task.Delay(delay, cancellationToken);
            }
            catch (Exception ex)
            {
                if (IsTransportError(ex)) InvalidateConnection();
                _logger.LogCritical(ex,
                    "CRITICAL: Failed to flush batches after {MaxRetries} attempts. " +
                    "Batch contained {TickCount} ticks, {TxCount} transactions, {LogCount} logs (last tick: {LastTick})",
                    maxRetries, tickCount, txCount, logCount, lastTick);
                throw;
            }
        }
    }

    private static bool IsTransportError(Exception ex)
    {
        for (var e = ex; e != null; e = e.InnerException)
        {
            if (e is HttpRequestException or IOException or SocketException) return true;
        }
        return false;
    }

    /// <summary>
    /// True when the exception indicates ClickHouse ran out of background threads
    /// (Code 439, CANNOT_SCHEDULE_TASK). Retrying rapidly makes it worse — the
    /// caller should back off longer and NOT give up (giving up kills the worker).
    /// </summary>
    private static bool IsClickHouseOverloaded(Exception ex)
    {
        for (var e = ex; e != null; e = e.InnerException)
        {
            if (e is ClickHouseServerException chEx && chEx.ErrorCode == 439) return true;
            if (e.Message.Contains("CANNOT_SCHEDULE_TASK", StringComparison.Ordinal)) return true;
        }
        return false;
    }

    private static readonly DateTime UnixEpoch = new(1970, 1, 1, 0, 0, 0, DateTimeKind.Utc);

    /// <summary>
    /// Parses a timestamp string from Bob, handling:
    /// - ISO 8601 strings ("2026-02-18T10:30:45.123Z")
    /// - Unix epoch in seconds ("1739856000")
    /// - Unix epoch in milliseconds ("1739856000000")
    /// Falls back to DateTime.UtcNow if unparseable.
    /// </summary>
    private static DateTime ParseTimestamp(string? raw)
    {
        if (string.IsNullOrEmpty(raw))
            return DateTime.UtcNow;

        // Try ISO 8601 first (most common)
        if (DateTime.TryParse(raw, System.Globalization.CultureInfo.InvariantCulture,
                System.Globalization.DateTimeStyles.AdjustToUniversal | System.Globalization.DateTimeStyles.AssumeUniversal,
                out var iso))
            return iso;

        // Try numeric (Unix epoch in seconds or milliseconds)
        if (long.TryParse(raw, out var numeric))
        {
            // Heuristic: values > 1e12 are milliseconds, otherwise seconds
            if (numeric > 1_000_000_000_000)
                return UnixEpoch.AddMilliseconds(numeric);
            else
                return UnixEpoch.AddSeconds(numeric);
        }

        return DateTime.UtcNow;
    }

    /// <summary>INSERT the current prediction-phase batches into their ClickHouse tables.
    /// Called from the main flush path on every batch — volumes are tiny (≤700 rows per
    /// flush worst case) so parameterised INSERTs beat bulk-copy ceremony here.  Each
    /// table is a ReplacingMergeTree so a re-run of the same tick is idempotent.</summary>
    private async Task FlushPredictionBatchesAsync(CancellationToken cancellationToken)
    {
        if (_connection == null) return;

        if (_predictionSwitchBatch.Count > 0)
        {
            foreach (var r in _predictionSwitchBatch)
            {
                await using var cmd = _connection.CreateCommand();
                cmd.CommandText = @"INSERT INTO prediction_switch
                    (epoch, switch_tick, first_hour, computors_qualified, timestamp)
                    VALUES ({epoch:UInt32}, {tick:UInt64}, {fh:UInt32}, {cq:UInt32}, {ts:DateTime64(3)})";
                AddParam(cmd, "epoch", r.Epoch);
                AddParam(cmd, "tick", r.SwitchTick);
                AddParam(cmd, "fh", r.FirstHour);
                AddParam(cmd, "cq", r.ComputorsQualified);
                AddParam(cmd, "ts", r.Timestamp);
                await cmd.ExecuteNonQueryAsync(cancellationToken);
            }
        }

        if (_predictionAnswerBatch.Count > 0)
        {
            foreach (var r in _predictionAnswerBatch)
            {
                await using var cmd = _connection.CreateCommand();
                cmd.CommandText = @"INSERT INTO prediction_answers
                    (epoch, hour, public_key, answer, solution_tick, solution_index_in_tick, close_tick, timestamp)
                    VALUES ({epoch:UInt32}, {hour:UInt32}, {pk:String}, {ans:UInt8}, {stick:UInt64}, {sidx:UInt32}, {ctick:UInt64}, {ts:DateTime64(3)})";
                AddParam(cmd, "epoch", r.Epoch);
                AddParam(cmd, "hour", r.Hour);
                AddParam(cmd, "pk", r.PublicKey);
                AddParam(cmd, "ans", r.Answer);
                AddParam(cmd, "stick", r.SolutionTick);
                AddParam(cmd, "sidx", r.SolutionIndexInTick);
                AddParam(cmd, "ctick", r.CloseTick);
                AddParam(cmd, "ts", r.Timestamp);
                await cmd.ExecuteNonQueryAsync(cancellationToken);
            }
        }

        if (_predictionResultBatch.Count > 0)
        {
            foreach (var r in _predictionResultBatch)
            {
                await using var cmd = _connection.CreateCommand();
                cmd.CommandText = @"INSERT INTO prediction_results
                    (epoch, hour, target, store_tick, timestamp)
                    VALUES ({epoch:UInt32}, {hour:UInt32}, {tgt:UInt8}, {tick:UInt64}, {ts:DateTime64(3)})";
                AddParam(cmd, "epoch", r.Epoch);
                AddParam(cmd, "hour", r.Hour);
                AddParam(cmd, "tgt", r.Target);
                AddParam(cmd, "tick", r.StoreTick);
                AddParam(cmd, "ts", r.Timestamp);
                await cmd.ExecuteNonQueryAsync(cancellationToken);
            }
        }
    }

    /// <summary>Project-local parameter adder — mirrors <c>WebPushService.AddParam</c> so the
    /// ClickHouse driver's typed parameter shape stays in one convention.</summary>
    private static void AddParam(System.Data.Common.DbCommand cmd, string name, object value)
    {
        cmd.Parameters.Add(new ClickHouse.Client.ADO.Parameters.ClickHouseDbParameter
            { ParameterName = name, Value = value });
    }

    private async Task UpdateLastTickAsync(ulong tick, CancellationToken cancellationToken)
    {
        if (_connection == null) return;

        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            INSERT INTO indexer_state (key, value, updated_at)
            VALUES ('last_tick', '{tick}', now64(3))";
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    private static IEnumerable<object[]> CreateTickDataReader(List<Tick> ticks)
    {
        foreach (var tick in ticks)
        {
            yield return new object[]
            {
                tick.TickNumber,
                tick.Epoch,
                tick.Timestamp,
                tick.TxCount,
                tick.TxCountFiltered,
                tick.LogCount,
                tick.LogCountFiltered,
                tick.CreatedAt,
                (byte)(tick.IsEmpty ? 1 : 0)
            };
        }
    }

    private static IEnumerable<object[]> CreateTransactionDataReader(List<Transaction> transactions)
    {
        foreach (var tx in transactions)
        {
            yield return new object[]
            {
                tx.Hash,
                tx.TickNumber,
                tx.Epoch,
                tx.FromAddress,
                tx.ToAddress,
                tx.Amount,
                tx.InputType,
                tx.InputData ?? string.Empty,
                tx.Executed ? (byte)1 : (byte)0,
                tx.LogIdFrom,
                tx.LogIdLength,
                tx.Timestamp,
                tx.CreatedAt
            };
        }
    }

    private static IEnumerable<object[]> CreateLogDataReader(List<Log> logs)
    {
        foreach (var log in logs)
        {
            yield return new object[]
            {
                log.TickNumber,
                log.Epoch,
                log.LogId,
                log.LogType,
                log.TxHash ?? string.Empty,
                log.InputType,
                log.SourceAddress ?? string.Empty,
                log.DestAddress ?? string.Empty,
                log.Amount,
                log.AssetName ?? string.Empty,
                log.RawData ?? string.Empty,
                log.Timestamp,
                log.CreatedAt
            };
        }
    }

    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;

        _batchLock.Dispose();
        _connection?.Dispose();
    }
}
