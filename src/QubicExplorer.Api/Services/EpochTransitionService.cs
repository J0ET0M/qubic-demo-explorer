using QubicExplorer.Shared.Constants;
using QubicExplorer.Shared.DTOs;

namespace QubicExplorer.Api.Services;

/// <summary>
/// Background service that validates epoch transitions.
/// When a new epoch is detected, it verifies that:
/// 1. We have all logs up to endTickStartLogId - 1
/// 2. Fetches end-epoch logs from Bob if missing
/// 3. Verifies the END_EPOCH log (type 255) with correct raw data exists
/// </summary>
public class EpochTransitionService : BackgroundService
{
    private const ulong END_EPOCH_OP_CODE = LogTypes.CustomMessageOpEndEpoch;

    private readonly IServiceProvider _serviceProvider;
    private readonly BobProxyService _bobProxy;
    private readonly ILogger<EpochTransitionService> _logger;
    private uint? _lastKnownEpoch;
    private bool _hasCriticalError;
    private uint? _criticalErrorEpoch;
    // Transient state: transition detected but Bob hasn't caught up yet (e.g.
    // end-tick logs still being processed on Bob's side). We retry every minute
    // until Bob is ready — separately from _criticalErrorEpoch, which is
    // reserved for genuine failures and gets the slow 30-min backoff.
    private uint? _pendingValidationEpoch;

    public EpochTransitionService(
        IServiceProvider serviceProvider,
        BobProxyService bobProxy,
        ILogger<EpochTransitionService> logger)
    {
        _serviceProvider = serviceProvider;
        _bobProxy = bobProxy;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("EpochTransitionService started");

        // Wait for other services to initialize
        await Task.Delay(TimeSpan.FromSeconds(15), stoppingToken);

        // First run: validate previous epoch on startup
        bool isFirstRun = true;

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await CheckEpochTransitionAsync(stoppingToken, isFirstRun);
                isFirstRun = false;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error in epoch transition service");
            }

            // Retry cadence:
            //   critical error → 30 min (genuine failure, don't hammer Bob)
            //   pending validation OR normal → 1 min (Bob catch-up is fast)
            var delay = _hasCriticalError
                ? TimeSpan.FromMinutes(30)
                : TimeSpan.FromMinutes(1);

            await Task.Delay(delay, stoppingToken);
        }
    }

    private async Task CheckEpochTransitionAsync(CancellationToken ct, bool validatePreviousEpoch = false)
    {
        using var scope = _serviceProvider.CreateScope();
        var queryService = scope.ServiceProvider.GetRequiredService<ClickHouseQueryService>();

        // Get current epoch from database
        var currentEpoch = await queryService.GetCurrentEpochAsync(ct);
        if (currentEpoch == null)
        {
            _logger.LogDebug("No current epoch found in database");
            return;
        }

        // If we have a critical error for a specific epoch, try to resolve it
        if (_hasCriticalError && _criticalErrorEpoch.HasValue)
        {
            _logger.LogWarning("Retrying epoch transition validation for epoch {Epoch} (critical error state)",
                _criticalErrorEpoch.Value);
            await ValidateEpochEndAsync(_criticalErrorEpoch.Value, queryService, ct);
            _lastKnownEpoch = currentEpoch.Value;
            return;
        }

        // Transient: previously detected a transition, but Bob wasn't ready.
        // Retry every minute (via the normal loop delay) until we succeed or
        // hit an actual critical failure.
        if (_pendingValidationEpoch.HasValue)
        {
            _logger.LogInformation("Retrying pending validation for epoch {Epoch}", _pendingValidationEpoch.Value);
            await ValidateEpochEndAsync(_pendingValidationEpoch.Value, queryService, ct);
            _lastKnownEpoch = currentEpoch.Value;
            return;
        }

        // On startup, validate the previous epoch
        if (validatePreviousEpoch && currentEpoch.Value > 0)
        {
            var previousEpoch = currentEpoch.Value - 1;
            _logger.LogInformation("Startup sanity check: validating previous epoch {Epoch}", previousEpoch);
            await ValidateEpochEndAsync(previousEpoch, queryService, ct);
            _lastKnownEpoch = currentEpoch.Value;
            return;
        }

        // Detect epoch change during normal operation
        if (_lastKnownEpoch.HasValue && currentEpoch.Value > _lastKnownEpoch.Value)
        {
            _logger.LogInformation("Epoch transition detected: {OldEpoch} -> {NewEpoch}",
                _lastKnownEpoch.Value, currentEpoch.Value);

            // Validate the previous epoch (now complete)
            await ValidateEpochEndAsync(_lastKnownEpoch.Value, queryService, ct);
        }

        _lastKnownEpoch = currentEpoch.Value;
    }

    private async Task ValidateEpochEndAsync(uint epoch, ClickHouseQueryService queryService, CancellationToken ct)
    {
        _logger.LogInformation("Validating epoch end for epoch {Epoch}", epoch);

        // Get epoch info from Bob
        var epochInfo = await _bobProxy.GetEpochInfoAsync(epoch, ct);
        if (epochInfo == null)
        {
            // Transient — Bob's network hiccups. Retry in 1 min, not 30.
            _logger.LogWarning("Could not get epoch info from Bob for epoch {Epoch}, will retry", epoch);
            SetPendingValidation(epoch);
            return;
        }

        // Bob knows about the epoch but hasn't finished processing the end-tick
        // logs yet. This is normal for a minute or two right after transition —
        // NOT a critical failure. Retry every minute until it lands.
        if (epochInfo.EndTickStartLogId == 0 || epochInfo.EndTickEndLogId == 0)
        {
            _logger.LogInformation("Epoch {Epoch} end-tick info not ready on Bob yet (endTickStartLogId={Start}, endTickEndLogId={End}) — will retry",
                epoch, epochInfo.EndTickStartLogId, epochInfo.EndTickEndLogId);
            SetPendingValidation(epoch);
            return;
        }

        _logger.LogInformation("Epoch {Epoch} end tick log range: {Start} - {End}",
            epoch, epochInfo.EndTickStartLogId, epochInfo.EndTickEndLogId);

        // Get the highest log_id in our database for this epoch
        var maxLogId = await queryService.GetMaxLogIdForEpochAsync(epoch, ct);
        _logger.LogInformation("Current max log_id in database for epoch {Epoch}: {MaxLogId}", epoch, maxLogId);

        var expectedMaxBeforeEndLogs = epochInfo.EndTickStartLogId - 1;

        // Case 1: We have more logs than expected - might already be complete
        if (maxLogId >= epochInfo.EndTickEndLogId)
        {
            _logger.LogInformation("Database already has all logs including end-epoch logs for epoch {Epoch}", epoch);
            await VerifyEndEpochLogAsync(epoch, epochInfo.EndTickStartLogId, epochInfo.EndTickEndLogId, queryService, ct);
            return;
        }

        // Case 2: We're missing some logs before the end tick — try to backfill from Bob
        if (maxLogId < expectedMaxBeforeEndLogs)
        {
            _logger.LogWarning(
                "Missing logs before end tick for epoch {Epoch}. Max log_id: {MaxLogId}, expected: {Expected}. Attempting to backfill from Bob...",
                epoch, maxLogId, expectedMaxBeforeEndLogs);

            var backfilled = await BackfillMissingLogsAsync(epoch, maxLogId, expectedMaxBeforeEndLogs, queryService, ct);
            if (!backfilled)
            {
                SetCriticalError(epoch, $"Failed to backfill missing logs. Have up to {maxLogId}, need up to {expectedMaxBeforeEndLogs}");
                return;
            }

            // Re-check: verify max log_id AND count to detect gaps
            maxLogId = await queryService.GetMaxLogIdForEpochAsync(epoch, ct);
            var logCount = await queryService.CountLogsInRangeAsync(epoch, 1, expectedMaxBeforeEndLogs, ct);
            _logger.LogInformation(
                "After backfill, epoch {Epoch}: max log_id={MaxLogId}, log count={Count}, expected={Expected}",
                epoch, maxLogId, logCount, expectedMaxBeforeEndLogs);

            if (maxLogId < expectedMaxBeforeEndLogs)
            {
                SetCriticalError(epoch, $"Backfill incomplete. Have up to {maxLogId}, still need up to {expectedMaxBeforeEndLogs}");
                return;
            }

            if (logCount < expectedMaxBeforeEndLogs)
            {
                _logger.LogWarning(
                    "Backfill has gaps: epoch {Epoch} has {Count} logs but expected {Expected} contiguous log IDs",
                    epoch, logCount, expectedMaxBeforeEndLogs);
            }
        }

        // Case 3: We have all logs up to endTickStartLogId - 1, need to fetch end epoch logs
        if (maxLogId == expectedMaxBeforeEndLogs || (maxLogId >= expectedMaxBeforeEndLogs && maxLogId < epochInfo.EndTickEndLogId))
        {
            _logger.LogInformation("Fetching end epoch logs for epoch {Epoch} (logs {Start} to {End})",
                epoch, epochInfo.EndTickStartLogId, epochInfo.EndTickEndLogId);

            var endLogs = await _bobProxy.GetEndEpochLogsAsync(epoch, ct);
            if (endLogs == null || endLogs.Count == 0)
            {
                // Transient — Bob might just not have replied properly yet.
                // Retry every minute; only escalate to critical if it persists.
                _logger.LogWarning("End epoch logs not returned by Bob for epoch {Epoch}, will retry", epoch);
                SetPendingValidation(epoch);
                return;
            }

            _logger.LogInformation("Received {Count} end epoch logs for epoch {Epoch}", endLogs.Count, epoch);

            // Insert the end epoch logs
            await queryService.InsertEndEpochLogsAsync(epoch, endLogs, ct);
            _logger.LogInformation("Inserted {Count} end epoch logs for epoch {Epoch}", endLogs.Count, epoch);

            // Verify the END_EPOCH log exists
            await VerifyEndEpochLogAsync(epoch, epochInfo.EndTickStartLogId, epochInfo.EndTickEndLogId, queryService, ct);
        }
    }

    private async Task VerifyEndEpochLogAsync(
        uint epoch,
        ulong startLogId,
        ulong endLogId,
        ClickHouseQueryService queryService,
        CancellationToken ct)
    {
        // Look for log type 255 (CUSTOM_MESSAGE) with END_EPOCH raw data
        var hasEndEpochLog = await queryService.HasEndEpochLogAsync(epoch, startLogId, endLogId, END_EPOCH_OP_CODE, ct);

        if (!hasEndEpochLog)
        {
            _logger.LogCritical(
                "CRITICAL: END_EPOCH log (type 255 with OP code {OpCode}) not found for epoch {Epoch} in log range {Start}-{End}",
                END_EPOCH_OP_CODE, epoch, startLogId, endLogId);
            SetCriticalError(epoch, $"END_EPOCH log not found in log range {startLogId}-{endLogId}");
            return;
        }

        _logger.LogInformation("✓ Epoch {Epoch} transition validated successfully - END_EPOCH log found", epoch);
        ClearCriticalError();

        // Update epoch_meta to mark as complete
        var epochMeta = await queryService.GetEpochMetaAsync(epoch, ct);
        if (epochMeta != null && !epochMeta.IsComplete)
        {
            // Boundary-only update (mark complete): preserve existing stats rather
            // than re-inserting a zeroed row. ComputeAndStoreEpochStatsAsync below
            // then fills the real stats, but preserving here avoids a transient
            // zero window and survives a later failure of that call.
            await queryService.UpsertEpochBoundaryAsync(
                epoch,
                epochMeta.InitialTick,
                epochMeta.EndTick,
                epochMeta.EndTickStartLogId,
                epochMeta.EndTickEndLogId,
                true, // Mark as complete
                ct);
            _logger.LogInformation("Marked epoch {Epoch} as complete in epoch_meta", epoch);

            // Compute and store final epoch stats (immutable after this)
            await queryService.ComputeAndStoreEpochStatsAsync(epoch, ct);

            // Capture emissions for this epoch
            await CaptureEmissionsAsync(epoch, epochMeta.EndTick, queryService, ct);

            // Persist emission breakdown (ARB + donations) for this epoch
            await PersistEmissionStatsAsync(epoch, queryService, ct);
        }
        else if (epochMeta != null && epochMeta.IsComplete)
        {
            // Check if emissions already captured
            if (!await queryService.IsEmissionImportedAsync(epoch, ct))
            {
                await CaptureEmissionsAsync(epoch, epochMeta.EndTick, queryService, ct);
            }

            // Persist emission breakdown if not yet done
            await PersistEmissionStatsAsync(epoch, queryService, ct);
        }
    }

    /// <summary>
    /// Captures emissions from the end-epoch tick for all computors.
    /// Emissions are transfers FROM zero address TO computor addresses.
    /// </summary>
    private async Task CaptureEmissionsAsync(uint epoch, ulong endTick, ClickHouseQueryService queryService, CancellationToken ct)
    {
        try
        {
            // Check if already captured
            if (await queryService.IsEmissionImportedAsync(epoch, ct))
            {
                _logger.LogDebug("Emissions already captured for epoch {Epoch}", epoch);
                return;
            }

            // Get computor flow service
            using var scope = _serviceProvider.CreateScope();
            var flowService = scope.ServiceProvider.GetRequiredService<ComputorFlowService>();

            // Ensure computors are imported for this epoch
            if (!await flowService.EnsureComputorsImportedAsync(epoch, ct))
            {
                _logger.LogWarning("Could not import computors for epoch {Epoch}, skipping emission capture", epoch);
                return;
            }

            // Get computor addresses and build index map
            var computorList = await queryService.GetComputorsAsync(epoch, ct);
            if (computorList == null || computorList.Computors.Count == 0)
            {
                _logger.LogWarning("No computors found for epoch {Epoch}, skipping emission capture", epoch);
                return;
            }

            var computorAddresses = computorList.Computors.Select(c => c.Address).ToHashSet();
            var addressToIndex = computorList.Computors.ToDictionary(c => c.Address, c => (int)c.Index);

            // Capture emissions
            var (count, total) = await queryService.CaptureEmissionsForEpochAsync(
                epoch, endTick, computorAddresses, addressToIndex, ct);

            if (count > 0)
            {
                _logger.LogInformation(
                    "✓ Captured emissions for epoch {Epoch}: {Count} computors received {Total} total",
                    epoch, count, total);
            }
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to capture emissions for epoch {Epoch}", epoch);
        }
    }

    /// <summary>
    /// Fetches missing logs from Bob by ID range and inserts them into ClickHouse.
    /// Fetches in batches to avoid overwhelming Bob.
    /// </summary>
    private async Task<bool> BackfillMissingLogsAsync(
        uint epoch, ulong currentMaxLogId, ulong targetMaxLogId,
        ClickHouseQueryService queryService, CancellationToken ct)
    {
        const int batchSize = 5000;
        var startLogId = (long)(currentMaxLogId + 1);
        var endLogId = (long)targetMaxLogId;
        var totalToFetch = endLogId - startLogId + 1;

        _logger.LogInformation(
            "Backfilling {Count} missing logs for epoch {Epoch} (log_id {Start} to {End})",
            totalToFetch, epoch, startLogId, endLogId);

        var totalInserted = 0;
        var currentStart = startLogId;

        while (currentStart <= endLogId)
        {
            var currentEnd = Math.Min(currentStart + batchSize - 1, endLogId);

            _logger.LogInformation("Fetching log batch from Bob: epoch {Epoch}, log_id {Start}-{End}",
                epoch, currentStart, currentEnd);

            var logs = await _bobProxy.GetLogsByIdRangeAsync(epoch, currentStart, currentEnd, ct);
            if (logs == null || logs.Count == 0)
            {
                _logger.LogError(
                    "Bob returned no logs for epoch {Epoch}, range {Start}-{End}. Backfill aborted.",
                    epoch, currentStart, currentEnd);
                return false;
            }

            await queryService.InsertEndEpochLogsAsync(epoch, logs, ct);
            totalInserted += logs.Count;

            _logger.LogInformation("Inserted {Count} backfilled logs (batch {Start}-{End})",
                logs.Count, currentStart, currentEnd);

            currentStart = currentEnd + 1;
        }

        _logger.LogInformation("Backfill complete for epoch {Epoch}: inserted {Count} logs", epoch, totalInserted);
        return true;
    }

    /// <summary>
    /// Persists the emission breakdown (computor, ARB, donations) for a completed epoch.
    /// Queries the GQMPROP donation table and delegates to ClickHouseQueryService.
    /// </summary>
    private async Task PersistEmissionStatsAsync(uint epoch, ClickHouseQueryService queryService, CancellationToken ct)
    {
        try
        {
            var donationTable = await _bobProxy.GetRevenueDonationTableAsync(ct);
            var persisted = await queryService.PersistSingleEpochEmissionStatsAsync(epoch, donationTable, ct);
            if (persisted)
                _logger.LogInformation("Emission stats persisted for epoch {Epoch}", epoch);
            else
                _logger.LogWarning("Could not persist emission stats for epoch {Epoch} (no computor data yet?)", epoch);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to persist emission stats for epoch {Epoch}", epoch);
        }
    }

    private void SetCriticalError(uint epoch, string message)
    {
        _hasCriticalError = true;
        _criticalErrorEpoch = epoch;
        // Escalating out of pending — this is a real problem now.
        _pendingValidationEpoch = null;
        _logger.LogCritical("Epoch transition critical error for epoch {Epoch}: {Message}. Will retry in 30 minutes.",
            epoch, message);
    }

    private void SetPendingValidation(uint epoch)
    {
        _pendingValidationEpoch = epoch;
    }

    private void ClearCriticalError()
    {
        if (_hasCriticalError)
        {
            _logger.LogInformation("Critical error state cleared");
        }
        _hasCriticalError = false;
        _criticalErrorEpoch = null;
        _pendingValidationEpoch = null;
    }
}
