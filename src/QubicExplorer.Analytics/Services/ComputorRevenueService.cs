using ClickHouse.Client.ADO;
using Microsoft.Extensions.Options;
using Qubic.Core;
using QubicExplorer.Shared.Configuration;
using QubicExplorer.Shared.DTOs;
using QubicExplorer.Shared.Services;

namespace QubicExplorer.Analytics.Services;

/// <summary>
/// Computes per-computor revenue for an epoch.
///
/// For epochs ≥ <see cref="RevenueV2Calculator.DefaultV2FromEpoch"/> (qubic core PR #829)
/// uses the V2 additive-bonus formula: M = (17·tx + 3·oracle)/20 combined with a DOGE
/// mining factor via revenue = IPC × M × (S² + B·E) / (S·(S+B)·S). TX uses a 1351-tick
/// sliding window (per-tick log score normalised by window sum), oracle replaces vote
/// (vote is kept only as a metric), and DOGE-only mining (XMR removed in PR #844).
///
/// For older epochs, computes the legacy V1 multiplicative formula
/// (txFactor × voteFactor × miningFactor × IPC / S³).
///
/// Runs periodically in the Analytics service and persists to ClickHouse.
/// </summary>
public class ComputorRevenueService : IDisposable
{
    private readonly ClickHouseConnection _connection;
    private readonly BobProxyService _bobProxy;
    private readonly AddressLabelService _labelService;
    private readonly ILogger<ComputorRevenueService> _logger;
    private bool _disposed;

    private const ulong ScalingThreshold = (ulong)QubicConstants.RevenueScalingThreshold;
    private const uint V2FromEpoch = RevenueV2Calculator.DefaultV2FromEpoch;
    private const uint MultiDimFromEpoch = MultiDimRevenueCalculator.DefaultMultiDimFromEpoch;

    public ComputorRevenueService(
        IOptions<ClickHouseOptions> options,
        BobProxyService bobProxy,
        AddressLabelService labelService,
        ILogger<ComputorRevenueService> logger)
    {
        _bobProxy = bobProxy;
        _labelService = labelService;
        _logger = logger;
        _connection = new ClickHouseConnection(options.Value.ConnectionString);
        _connection.Open();
    }

    /// <summary>
    /// Calculate revenue for the current epoch and persist to ClickHouse.
    /// Called periodically by AnalyticsSnapshotService.
    /// </summary>
    public async Task ComputeAndPersistAsync(uint epoch, CancellationToken ct)
    {
        var result = await CalculateRevenueAsync(epoch, ct);
        if (result == null) return;

        await PersistRevenueAsync(result, ct);
    }

    public async Task<ComputorRevenueDto?> CalculateRevenueAsync(uint epoch, CancellationToken ct)
    {
        _logger.LogInformation("Calculating computor revenue for epoch {Epoch}", epoch);

        // Get computor addresses for this epoch (ClickHouse-first; see GetComputorAddressesAsync).
        var addresses = await GetComputorAddressesAsync(epoch, ct);
        if (addresses == null || addresses.Count != QubicConstants.NumberOfComputors)
        {
            _logger.LogWarning("Could not get computor list for epoch {Epoch}", epoch);
            return null;
        }

        var useV2 = epoch >= V2FromEpoch;

        // V1 / shared score sources
        var txScoresV1 = await CalculateTxScoresAsync(epoch, ct);
        var voteScores = await CalculateVoteScoresAsync(epoch, addresses, ct);
        var miningScores = await CalculateMiningScoresAsync(epoch, addresses, ct);

        // DOGE / custom-mining is retired on current mainnet (core revenue.h
        // sets REVENUE_DOGE_DISABLED = 1). Hard cutoff by epoch, with an
        // all-zero heuristic as a safety net for anything in between — so a
        // single straggler miner submitting shares after the cutoff cannot
        // "unretire" the view. Mirrors core: force miningFactor to SCALE for
        // everyone so mining doesn't drag revenue to zero.
        var miningDisabled = epoch >= RevenueV2Calculator.DogeDisabledFromEpoch
                          || miningScores.All(s => s == 0);

        // V1 quorum + factors (kept for divergence monitoring; older epochs use this as "active").
        var txQuorum = GetQuorumScore(txScoresV1);
        var voteQuorum = GetQuorumScore(voteScores);
        var miningQuorumV1 = GetQuorumScore(miningScores);

        var txFactorsV1 = ComputeFactors(txScoresV1, txQuorum);
        var voteFactorsV1 = ComputeFactors(voteScores, voteQuorum);
        var miningFactorsV1 = miningDisabled
            ? Enumerable.Repeat((ulong)ScalingThreshold, QubicConstants.NumberOfComputors).ToArray()
            : ComputeFactors(miningScores, miningQuorumV1);

        if (miningDisabled)
        {
            _logger.LogInformation(
                "Mining disabled for epoch {Epoch} (DOGE share packets all zero) — forcing miningFactor=SCALE for all computors (mirrors core REVENUE_DOGE_DISABLED)",
                epoch);
        }

        // V1 revenue = (tx × vote × mining) × IPC / S³.
        var revenuesV1 = new long[QubicConstants.NumberOfComputors];
        for (int i = 0; i < QubicConstants.NumberOfComputors; i++)
        {
            ulong combined = txFactorsV1[i] * voteFactorsV1[i] * miningFactorsV1[i];
            revenuesV1[i] = (long)(combined * (ulong)QubicConstants.IssuancePerComputor
                / ScalingThreshold / ScalingThreshold / ScalingThreshold);
        }

        // V2 — sliding-window TX, oracle factor, DOGE-only mining, additive bonus formula.
        // For epochs before V2FromEpoch we still compute V2 with what we have but don't make it active.
        var (perTickTxCount, initialTick) = await GetPerTickTxCountsAsync(epoch, ct);
        var oracleScores = await CalculateOracleScoresAsync(epoch, ct);

        // When mining is disabled we hand the calculators a synthetic "all-max"
        // mining-scores vector so their internal rank/quorum math produces
        // miningFactor = SCALE (matches core REVENUE_DOGE_DISABLED). Historical
        // epochs with real DOGE participation pass through unchanged.
        var miningScoresForFormulas = miningDisabled
            ? Enumerable.Repeat((ulong)ScalingThreshold, QubicConstants.NumberOfComputors).ToArray()
            : miningScores;

        // Picks the legacy (1025-entry) or extended (4097-entry, PR #881) gTxRevenuePoints
        // table depending on the epoch. See QubicProtocolParams.NewTxLimitsFromEpoch.
        var v2 = RevenueV2Calculator.Compute(
            (long)initialTick, perTickTxCount, oracleScores, miningScoresForFormulas, epoch);

        // Quorum scores for the V2 inputs (sliding-window TX and oracle), reported at top level.
        ulong slidingTxQuorum = ComputeQuorumScore(v2.SlidingWindowTxScoreFull);
        ulong oracleQuorum = ComputeQuorumScore(oracleScores);
        // For V2, mining is the same DOGE counter as V1 → reuse miningQuorumV1.

        // Multi-dimension revenue (qubic v1.296.0) — the active/paid formula from epoch 218.
        // Computed alongside V1/V2 so the divergence stays visible. Uses the SAME oracle + DOGE
        // inputs as V2; only the TX dimension is new (asymmetric-L2 over per-tick observations).
        var useMultiDim = epoch >= MultiDimFromEpoch;
        MultiDimRevenueCalculator.Result? md = null;
        ulong multiDimTxQuorum = 0;
        if (useMultiDim)
        {
            var dimMap = new RevenueDimensionMap(addresses);
            var obsByTick = await GetPerTickObservationsAsync(epoch, initialTick, perTickTxCount.Length, dimMap, ct);
            md = MultiDimRevenueCalculator.Compute((long)initialTick, obsByTick, oracleScores, miningScoresForFormulas, epoch);
            multiDimTxQuorum = ComputeQuorumScore(md.TxScore);
        }

        int activeFormula = useMultiDim ? 3 : useV2 ? 2 : 1;

        // Build result entries
        var entries = new ComputorRevenueEntryDto[QubicConstants.NumberOfComputors];
        long totalRevenue = 0;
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
        }

        _logger.LogInformation(
            "Revenue computed for epoch {Epoch}: formula={Formula}, totalRev={Total} (V1 sum={V1Sum}, V2 sum={V2Sum}, multiDim sum={MdSum})",
            epoch, activeFormula, totalRevenue, revenuesV1.Sum(), v2.Revenue.Sum(), md?.Revenue.Sum() ?? 0);

        // Highest indexed tick this snapshot reflects = last tick of the per-tick window
        // (perTickTxCount spans initialTick..maxTick). This is the "valid up to" tick.
        ulong dataTick = perTickTxCount.Length > 0
            ? initialTick + (ulong)perTickTxCount.Length - 1
            : 0;

        return new ComputorRevenueDto(
            Epoch: epoch,
            ComputorCount: QubicConstants.NumberOfComputors,
            IssuanceRate: QubicConstants.IssuanceRate,
            TxQuorumScore: useMultiDim ? multiDimTxQuorum : useV2 ? slidingTxQuorum : txQuorum,
            VoteQuorumScore: voteQuorum,
            OracleQuorumScore: oracleQuorum,
            MiningQuorumScore: miningQuorumV1,
            ActiveFormula: activeFormula,
            TotalComputorRevenue: totalRevenue,
            ArbRevenue: QubicConstants.IssuanceRate - totalRevenue,
            Computors: entries,
            DataTick: dataTick,
            MiningDisabled: miningDisabled
        );
    }

    /// <summary>
    /// Computor addresses (index 0..675) for the epoch, sourced from the ClickHouse
    /// <c>computors</c> table the indexer imports. Revenue no longer depends on a healthy
    /// Bob WebSocket for this static, per-epoch list — a slow/unreachable node was timing
    /// out GetComputors and (via the request abort) dropping the socket, starving the calc.
    /// Falls back to Bob only if the table has not been imported for this epoch yet.
    /// </summary>
    private async Task<List<string>?> GetComputorAddressesAsync(uint epoch, CancellationToken ct)
    {
        var addresses = new List<string>(QubicConstants.NumberOfComputors);
        await using (var cmd = _connection.CreateCommand())
        {
            cmd.CommandText = $@"
                SELECT address FROM computors
                WHERE epoch = {epoch}
                ORDER BY computor_index";
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
                addresses.Add(reader.GetString(0));
        }

        if (addresses.Count == QubicConstants.NumberOfComputors)
            return addresses;

        // ClickHouse not yet populated for this epoch — fall back to Bob.
        _logger.LogWarning(
            "computors table has {Count} rows for epoch {Epoch} (expected {Expected}); falling back to Bob",
            addresses.Count, epoch, QubicConstants.NumberOfComputors);
        var bob = await _bobProxy.GetComputorsAsync(epoch, ct);
        return bob?.Computors;
    }

    /// <summary>
    /// Build sparse per-tick observation vectors for multi-dimension revenue. One streaming query,
    /// grouped server-side by (tick, from, to) — every (from, to) pair maps to exactly one dimension,
    /// so grouping is exact and collapses up to NUMBER_OF_TRANSACTIONS_PER_TICK rows/tick into a few.
    /// Returns a list indexed by (tick - initialTick); gap/empty ticks get an empty dictionary.
    /// No `executed` filter — core categorizes every transaction INCLUDED in the tick, regardless of
    /// execution success (matches ticks.tx_count).
    /// </summary>
    private async Task<List<Dictionary<int, ushort>>> GetPerTickObservationsAsync(
        uint epoch, ulong initialTick, int totalTicks, RevenueDimensionMap dimMap, CancellationToken ct)
    {
        var obs = new List<Dictionary<int, ushort>>(totalTicks);
        for (int i = 0; i < totalTicks; i++) obs.Add(new Dictionary<int, ushort>());
        if (totalTicks <= 0) return obs;

        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            SELECT tick_number, from_address, to_address, count() AS cnt
            FROM transactions
            WHERE epoch = {epoch}
            GROUP BY tick_number, from_address, to_address
            ORDER BY tick_number";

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

    /// <summary>
    /// Per-tick TX counts for the epoch range. Returns (counts, initialTick) where
    /// counts is indexed by (tick - initialTick). Length = (latestTick - initialTick + 1).
    /// </summary>
    private async Task<(ushort[] PerTick, ulong InitialTick)> GetPerTickTxCountsAsync(uint epoch, CancellationToken ct)
    {
        // Get the epoch's initial tick (start of the window).
        ulong initialTick = 0;
        await using (var metaCmd = _connection.CreateCommand())
        {
            metaCmd.CommandText = $"SELECT initial_tick FROM epoch_meta FINAL WHERE epoch = {epoch}";
            var r = await metaCmd.ExecuteScalarAsync(ct);
            if (r != null && r != DBNull.Value)
                initialTick = Convert.ToUInt64(r);
        }

        ulong maxTick = 0;
        await using (var maxCmd = _connection.CreateCommand())
        {
            maxCmd.CommandText = $"SELECT max(tick_number) FROM ticks WHERE epoch = {epoch}";
            var r = await maxCmd.ExecuteScalarAsync(ct);
            if (r != null && r != DBNull.Value)
                maxTick = Convert.ToUInt64(r);
        }

        if (initialTick == 0 || maxTick < initialTick)
            return (Array.Empty<ushort>(), initialTick);

        var totalTicks = (int)(maxTick - initialTick + 1);
        var perTick = new ushort[totalTicks];

        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $"SELECT tick_number, tx_count FROM ticks WHERE epoch = {epoch} AND is_empty = 0 AND tx_count > 0";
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
    /// Per-computor oracle revenue points for the epoch (= estimated_points).
    /// For completed epochs this reads the precomputed aggregate (oracle_computor_summary). That
    /// table is only built at epoch end, so for the IN-PROGRESS epoch it's empty — in which case
    /// we compute a LIVE running estimate straight from oracle_query_events using the same
    /// definition the aggregate uses (a computor scores for each query it committed to at/before
    /// that query's 2/3-quorum cutoff tick, or any commit if the query never reached quorum). This
    /// gives the oracle factor a real value DURING the epoch instead of the neutral "all-full"
    /// valve. The estimate converges to the final aggregate as more reveals land.
    /// </summary>
    private async Task<ulong[]> CalculateOracleScoresAsync(uint epoch, CancellationToken ct)
    {
        var scores = new ulong[QubicConstants.NumberOfComputors];

        // 1. Precomputed aggregate (present for completed epochs).
        bool summaryHadRows = false;
        await using (var cmd = _connection.CreateCommand())
        {
            cmd.CommandText = $@"
                SELECT computor_index, estimated_points
                FROM oracle_computor_summary FINAL
                WHERE epoch = {epoch}";
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                summaryHadRows = true;
                int idx = reader.GetFieldValue<ushort>(0);
                long pts = Convert.ToInt64(reader.GetValue(1));
                if (idx >= 0 && idx < scores.Length && pts > 0)
                    scores[idx] = (ulong)pts;
            }
        }

        if (summaryHadRows)
            return scores;

        // 2. In-progress epoch (no aggregate yet) → live estimate from raw events.
        const int Quorum = QubicConstants.Quorum; // 451 = 676 * 2/3 + 1
        await using (var liveCmd = _connection.CreateCommand())
        {
            liveCmd.CommandText = $@"
                WITH q AS (
                    SELECT
                        query_id,
                        arraySort(groupArrayIf(tick_number, event_type = 0)) AS commit_ticks,
                        countIf(event_type = 0) AS total_commits
                    FROM oracle_query_events
                    WHERE epoch = {epoch}
                    GROUP BY query_id
                ),
                qc AS (
                    SELECT
                        query_id,
                        if(total_commits >= {Quorum}, arrayElement(commit_ticks, {Quorum}), 0) AS quorum_cutoff_tick
                    FROM q
                )
                SELECT
                    e.computor_index AS computor_index,
                    countIf(e.event_type = 0
                            AND (qc.quorum_cutoff_tick = 0 OR e.tick_number <= qc.quorum_cutoff_tick)
                    ) AS estimated_points
                FROM oracle_query_events e
                LEFT JOIN qc ON qc.query_id = e.query_id
                WHERE e.epoch = {epoch}
                GROUP BY e.computor_index";
            await using var reader = await liveCmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                int idx = reader.GetFieldValue<ushort>(0);
                long pts = Convert.ToInt64(reader.GetValue(1));
                if (idx >= 0 && idx < scores.Length && pts > 0)
                    scores[idx] = (ulong)pts;
            }
        }

        return scores;
    }

    private static ulong ComputeQuorumScore(ulong[] scores)
    {
        if (scores.Length == 0) return 0;
        var sorted = (ulong[])scores.Clone();
        Array.Sort(sorted);
        Array.Reverse(sorted);
        int rank = RevenueV2Calculator.GlobalQuorumRank(scores.Length);
        return sorted[rank - 1];
    }

    private async Task PersistRevenueAsync(ComputorRevenueDto result, CancellationToken ct)
    {
        var computorsJson = System.Text.Json.JsonSerializer.Serialize(result.Computors);
        var escapedJson = computorsJson.Replace("'", "\\'");

        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            INSERT INTO computor_revenue
            (epoch, computor_count, issuance_rate, tx_quorum_score, vote_quorum_score,
             oracle_quorum_score, mining_quorum_score, active_formula,
             total_computor_revenue, arb_revenue, computors, data_tick, mining_disabled)
            VALUES
            ({result.Epoch}, {result.ComputorCount}, {result.IssuanceRate},
             {result.TxQuorumScore}, {result.VoteQuorumScore},
             {result.OracleQuorumScore}, {result.MiningQuorumScore}, {result.ActiveFormula},
             {result.TotalComputorRevenue}, {result.ArbRevenue}, '{escapedJson}', {result.DataTick},
             {(result.MiningDisabled ? 1 : 0)})";

        await cmd.ExecuteNonQueryAsync(ct);
        _logger.LogInformation("Persisted computor revenue for epoch {Epoch} (formula V{Formula}, {Active} active computors)",
            result.Epoch, result.ActiveFormula, result.Computors.Count(c => c.Revenue > 0));
    }

    /// <summary>
    /// Calculate TX scores from tick data. For each non-empty tick, the computor at
    /// (tick_number % 676) gets gTxRevenuePoints[min(tx_count, MaxTxPerTick)] added to their score.
    /// Cap and lookup table are epoch-aware: legacy 1024/1025 for epoch &lt; 214, extended
    /// 4096/4097 from PR #879/#881 for epoch ≥ 214.
    /// </summary>
    private async Task<ulong[]> CalculateTxScoresAsync(uint epoch, CancellationToken ct)
    {
        var scores = new ulong[QubicConstants.NumberOfComputors];
        var maxIdx = QubicProtocolParams.GetMaxTxPerTick(epoch);
        var lut = QubicProtocolParams.GetTxRevenuePoints(epoch);

        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $"SELECT tick_number, tx_count FROM ticks WHERE epoch = {epoch} AND is_empty = 0 AND tx_count > 0";

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var tickNumber = reader.GetFieldValue<ulong>(0);
            var txCount = reader.GetFieldValue<uint>(1);
            var computorIdx = (int)(tickNumber % QubicConstants.NumberOfComputors);
            var pointIdx = Math.Min((int)txCount, maxIdx);
            scores[computorIdx] += lut[pointIdx];
        }

        return scores;
    }

    private async Task<ulong[]> CalculateVoteScoresAsync(uint epoch, IReadOnlyList<string> addresses, CancellationToken ct)
    {
        return await CalculatePackedScoresAsync(epoch, CoreTransactionInputTypes.VoteCounter, addresses, ct);
    }

    private async Task<ulong[]> CalculateMiningScoresAsync(uint epoch, IReadOnlyList<string> addresses, CancellationToken ct)
    {
        // qubic core PR #844 removed XMR (input_type 8) and replaced it with DOGE (input_type 11).
        // V2 epochs read DOGE; older epochs keep reading the legacy XMR counter so historical V1
        // numbers stay reproducible.
        var inputType = epoch >= V2FromEpoch
            ? RevenueV2Calculator.DogeSharesInputType
            : CoreTransactionInputTypes.CustomMiningShareCounter;
        return await CalculatePackedScoresAsync(epoch, inputType, addresses, ct);
    }

    /// <summary>
    /// Generic method to calculate scores from packed 10-bit transaction data.
    /// Used for both vote counter (type 1) and custom mining shares (type 8).
    /// </summary>
    private async Task<ulong[]> CalculatePackedScoresAsync(
        uint epoch, ushort inputType, IReadOnlyList<string> addresses, CancellationToken ct)
    {
        // Build computor address → index lookup for validation
        var computorIndexByAddress = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
        for (int i = 0; i < addresses.Count; i++)
            computorIndexByAddress[addresses[i]] = i;

        var isVoteCounter = inputType == CoreTransactionInputTypes.VoteCounter;
        var scores = new ulong[QubicConstants.NumberOfComputors];
        var burnAddress = AddressLabelService.BurnAddress;
        var exactHexLen = CoreTransactionInputTypes.PackedComputorInputSize * 2;
        var dataHexLen = CoreTransactionInputTypes.PackedComputorDataSize * 2;

        // NO `executed = 1` filter: VoteCounter (type 1) and DogeMiningShare
        // (type 11) are core protocol transactions emitted by tick leaders,
        // not user txs. They do NOT go through contract execution, so Bob
        // returns Executed=null for them → the indexer stores executed=false.
        // Filtering on executed=1 silently drops every such row, zeroing out
        // every computor's vote and mining score. (OracleEventService — same
        // class of protocol tx — has always correctly skipped this filter.)
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $@"
            SELECT tick_number, from_address, input_data FROM transactions
            WHERE epoch = {epoch}
              AND input_type = {inputType}
              AND to_address = '{burnAddress}'
            ORDER BY tick_number, hash";

        var seenTicks = new HashSet<ulong>();
        int processed = 0, skippedSize = 0, skippedDuplicate = 0, skippedValidation = 0;

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var tickNumber = reader.GetFieldValue<ulong>(0);

            if (!seenTicks.Add(tickNumber))
            {
                skippedDuplicate++;
                continue;
            }

            var fromAddress = reader.GetString(1);
            var inputDataHex = reader.GetString(2);
            if (string.IsNullOrEmpty(inputDataHex)) { skippedSize++; continue; }

            var hex = inputDataHex.StartsWith("0x", StringComparison.OrdinalIgnoreCase)
                ? inputDataHex[2..] : inputDataHex;

            if (hex.Length != exactHexLen) { skippedSize++; continue; }

            byte[] data;
            try { data = Convert.FromHexString(hex[..dataHexLen]); }
            catch (FormatException) { skippedSize++; continue; }

            // Validate packet
            var computorIdx = computorIndexByAddress.GetValueOrDefault(fromAddress, -1);
            if (!ValidatePackedPacket(data, computorIdx, isVoteCounter))
            {
                skippedValidation++;
                continue;
            }

            for (int i = 0; i < QubicConstants.NumberOfComputors; i++)
                scores[i] += Extract10Bit(data, i);

            processed++;
        }

        _logger.LogDebug(
            "Parsed input_type={Type} for epoch {Epoch}: {Processed} processed, {SkippedSize} skipped (size), {SkippedDup} skipped (dup), {SkippedVal} skipped (validation)",
            inputType, epoch, processed, skippedSize, skippedDuplicate, skippedValidation);
        return scores;
    }

    private static bool ValidatePackedPacket(byte[] data, int computorIdx, bool isVoteCounter)
    {
        if (isVoteCounter)
        {
            ulong sum = 0;
            var values = new uint[QubicConstants.NumberOfComputors];
            for (int i = 0; i < QubicConstants.NumberOfComputors; i++)
            {
                values[i] = Extract10Bit(data, i);
                sum += values[i];
            }

            // Sum of all votes must be >= (676 - 1) * 451 = 304,425
            if (sum < (ulong)(QubicConstants.NumberOfComputors - 1) * (ulong)QubicConstants.Quorum)
                return false;

            // Own vote count must be zero
            if (computorIdx >= 0 && computorIdx < QubicConstants.NumberOfComputors && values[computorIdx] != 0)
                return false;
        }
        else
        {
            // Mining packets: own count must be zero
            if (computorIdx >= 0 && computorIdx < QubicConstants.NumberOfComputors)
            {
                var ownValue = Extract10Bit(data, computorIdx);
                if (ownValue != 0)
                    return false;
            }
        }

        return true;
    }

    // Extract10Bit + ValidatePackedPacket → PackedComputorData.* (shared).
    // Wrappers kept for existing call sites within this file; new code should
    // call through the helper directly.
    private static uint Extract10Bit(byte[] data, int idx) =>
        QubicExplorer.Shared.Services.PackedComputorData.Extract10Bit(data, idx);

    private static ulong GetQuorumScore(ulong[] scores)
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

    private static ulong[] ComputeFactors(ulong[] scores, ulong quorumScore)
    {
        var factors = new ulong[QubicConstants.NumberOfComputors];
        for (int i = 0; i < QubicConstants.NumberOfComputors; i++)
        {
            if (scores[i] == 0)
                factors[i] = 0;
            else if (scores[i] >= quorumScore)
                factors[i] = ScalingThreshold;
            else
                factors[i] = ScalingThreshold * scores[i] / quorumScore;
        }
        return factors;
    }

    public void Dispose()
    {
        if (!_disposed)
        {
            _connection.Dispose();
            _disposed = true;
        }
    }
}
