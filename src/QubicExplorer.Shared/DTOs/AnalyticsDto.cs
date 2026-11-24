using System.Text.Json.Serialization;

namespace QubicExplorer.Shared.DTOs;

/// <summary>
/// Top address by volume
/// </summary>
public record TopAddressDto(
    string Address,
    string? Label,
    string? Type,
    ulong SentVolume,
    ulong ReceivedVolume,
    ulong TotalVolume,
    uint SentCount,
    uint ReceivedCount,
    uint TotalCount
);

/// <summary>
/// Flow node representing a counterparty in address flow
/// </summary>
public record FlowNodeDto(
    string Address,
    string? Label,
    string? Type,
    ulong TotalAmount,
    uint TransactionCount
);

/// <summary>
/// Address transaction flow (inbound/outbound counterparties)
/// </summary>
public record AddressFlowDto(
    string Address,
    string? Label,
    string? Type,
    List<FlowNodeDto> Inbound,
    List<FlowNodeDto> Outbound
);

/// <summary>
/// Smart contract usage statistics
/// </summary>
public record SmartContractUsageDto(
    string Address,
    string Name,
    int? ContractIndex,
    ulong CallCount,
    ulong TotalAmount,
    uint UniqueCallers
);

// =====================================================
// RICH LIST DTOs
// =====================================================

/// <summary>
/// Single entry in the rich list
/// </summary>
public record RichListEntryDto(
    int Rank,
    string Address,
    string? Label,
    string? Type,
    decimal Balance,
    string BalanceFormatted,
    decimal PercentageOfSupply
);

/// <summary>
/// Rich list response with pagination
/// </summary>
public record RichListDto(
    List<RichListEntryDto> Entries,
    int Page,
    int Limit,
    ulong TotalCount,
    int TotalPages,
    decimal TotalBalance,
    uint SnapshotEpoch
);

// =====================================================
// SUPPLY DASHBOARD DTOs
// =====================================================

/// <summary>
/// Individual donation recipient in an epoch emission
/// </summary>
public record EmissionDonationDto(
    string Address,
    string? Label,
    decimal Amount
);

/// <summary>
/// Epoch emission data point with full breakdown:
/// 1T = ComputorEmission + ArbRevenue + DonationTotal
/// </summary>
public record EmissionDataPointDto(
    uint Epoch,
    decimal ComputorEmission,
    decimal ArbRevenue,
    List<EmissionDonationDto> Donations,
    decimal DonationTotal,
    int ComputorCount
);

/// <summary>
/// Burn data point (per 4-hour snapshot window)
/// </summary>
public record BurnDataPointDto(
    uint Epoch,
    DateTime SnapshotAt,
    ulong BurnAmount,
    ulong BurnCount
);

/// <summary>
/// Supply dashboard overview
/// </summary>
public record SupplyDashboardDto(
    decimal CirculatingSupply,
    decimal TotalEmitted,
    decimal TotalBurned,
    decimal LatestEpochEmission,
    uint EpochCount,
    uint SnapshotEpoch,
    decimal SupplyCap,
    decimal SupplyCapProgress,
    List<EmissionDataPointDto> EmissionHistory,
    List<BurnDataPointDto> BurnHistory
);

// =====================================================
// GLASSNODE-STYLE ANALYTICS DTOs
// =====================================================

/// <summary>
/// Active address trend data point
/// </summary>
public record ActiveAddressTrendDto(
    uint? Epoch,
    DateTime? Date,
    ulong UniqueSenders,
    ulong UniqueReceivers,
    ulong TotalActive
);

/// <summary>
/// New vs returning addresses per epoch
/// </summary>
public record NewVsReturningDto(
    uint Epoch,
    ulong NewAddresses,
    ulong ReturningAddresses,
    ulong TotalAddresses
);

/// <summary>
/// Exchange flow data point
/// </summary>
public record ExchangeFlowDataPointDto(
    uint Epoch,
    ulong InflowVolume,
    uint InflowCount,
    ulong OutflowVolume,
    uint OutflowCount,
    long NetFlow
);

/// <summary>
/// Exchange flows summary
/// </summary>
public record ExchangeFlowDto(
    List<ExchangeFlowDataPointDto> DataPoints,
    ulong TotalInflow,
    ulong TotalOutflow
);

/// <summary>
/// Address that sent funds to an exchange (or to a deposit address when depth=2)
/// </summary>
public record ExchangeSenderDto(
    string Address,
    string? Label,
    string? Type,
    decimal TotalVolume,
    string TotalVolumeFormatted,
    uint TransactionCount,
    uint EpochCount,
    List<string>? ViaDepositAddresses = null,
    int? ClusterId = null
);

/// <summary>
/// A link between two addresses suggesting they belong to the same entity
/// </summary>
public record ClusterLinkDto(
    string Address1,
    string Address2,
    string Reason,
    decimal Volume
);

/// <summary>
/// A cluster of addresses likely belonging to the same entity
/// </summary>
public record AddressClusterDto(
    int ClusterId,
    List<string> Addresses,
    List<ClusterLinkDto> Links,
    decimal TotalVolume,
    string TotalVolumeFormatted
);

/// <summary>
/// Response for exchange senders query
/// </summary>
public record ExchangeSendersDto(
    List<AddressClusterDto> Clusters,
    List<ExchangeSenderDto> Senders,
    uint EpochsQueried,
    decimal MinAmount
);

/// <summary>
/// Holder bracket for distribution analysis
/// </summary>
public record HolderBracketDto(
    string Name,
    ulong Count,
    decimal Balance,
    decimal PercentageOfSupply
);

/// <summary>
/// Holder distribution (whale analysis)
/// </summary>
public record HolderDistributionDto(
    List<HolderBracketDto> Brackets,
    ulong TotalHolders,
    decimal TotalBalance,
    ConcentrationMetricsDto? Concentration = null
);

/// <summary>
/// Concentration metrics showing wealth distribution
/// </summary>
public record ConcentrationMetricsDto(
    decimal Top10Balance,
    decimal Top10Percent,
    decimal Top50Balance,
    decimal Top50Percent,
    decimal Top100Balance,
    decimal Top100Percent
);

/// <summary>
/// Historical snapshot of holder distribution
/// </summary>
public record HolderDistributionHistoryDto(
    uint Epoch,
    DateTime SnapshotAt,
    ulong TickStart,
    ulong TickEnd,
    List<HolderBracketDto> Brackets,
    ulong TotalHolders,
    decimal TotalBalance,
    ConcentrationMetricsDto Concentration,
    string DataSource
);

/// <summary>
/// Extended holder distribution with history
/// </summary>
public record HolderDistributionExtendedDto(
    HolderDistributionDto Current,
    List<HolderDistributionHistoryDto> History
);

/// <summary>
/// Average transaction size trend
/// </summary>
public record AvgTxSizeTrendDto(
    uint? Epoch,
    DateTime? Date,
    ulong TxCount,
    decimal TotalVolume,
    decimal AvgTxSize,
    decimal MedianTxSize
);

// =====================================================
// NETWORK STATS HISTORY DTOs
// =====================================================

/// <summary>
/// Historical snapshot of network statistics for a specific time window
/// </summary>
public record NetworkStatsHistoryDto(
    uint Epoch,
    DateTime SnapshotAt,
    ulong TickStart,
    ulong TickEnd,
    ulong TotalTransactions,
    ulong TotalTransfers,
    decimal TotalVolume,
    ulong UniqueSenders,
    ulong UniqueReceivers,
    ulong TotalActiveAddresses,
    ulong NewAddresses,
    ulong ReturningAddresses,
    decimal ExchangeInflowVolume,
    ulong ExchangeInflowCount,
    decimal ExchangeOutflowVolume,
    ulong ExchangeOutflowCount,
    decimal ExchangeNetFlow,
    ulong ScCallCount,
    ulong ScUniqueCallers,
    double AvgTxSize,
    double MedianTxSize,
    ulong NewUsers100MPlus,
    ulong NewUsers1BPlus,
    ulong NewUsers10BPlus
);

/// <summary>
/// Extended network stats with current and historical data
/// </summary>
public record NetworkStatsExtendedDto(
    NetworkStatsHistoryDto? Current,
    List<NetworkStatsHistoryDto> History
);

// =====================================================
// BURN STATS HISTORY DTOs
// =====================================================

/// <summary>
/// Historical snapshot of burn statistics for a specific time window
/// </summary>
public record BurnStatsHistoryDto(
    uint Epoch,
    DateTime SnapshotAt,
    ulong TickStart,
    ulong TickEnd,
    ulong TotalBurned,
    ulong BurnCount,
    ulong BurnAmount,
    ulong DustBurnCount,
    ulong DustBurned,
    ulong TransferBurnCount,
    ulong TransferBurned,
    ulong UniqueBurners,
    ulong LargestBurn,
    ulong CumulativeBurned
);

/// <summary>
/// Extended burn stats with current and historical data
/// </summary>
public record BurnStatsExtendedDto(
    BurnStatsHistoryDto? Current,
    List<BurnStatsHistoryDto> History,
    ulong AllTimeTotalBurned
);

/// <summary>
/// Per-epoch burn statistics derived from spectrum supply snapshots.
/// TotalBurned = (Epoch × 1 trillion) - CirculatingSupply
/// EpochBurned = TotalBurned[N] - TotalBurned[N-1]
/// </summary>
public record EpochBurnStatsDto(
    uint Epoch,
    decimal CirculatingSupply,
    decimal TotalEmitted,
    decimal TotalBurned
);

// =====================================================
// EPOCH COUNTDOWN DTOs
// =====================================================

/// <summary>
/// Epoch countdown data for displaying time remaining in current epoch
/// </summary>
public record EpochCountdownDto(
    uint CurrentEpoch,
    DateTime CurrentEpochStart,
    double AverageEpochDurationMs,
    DateTime EstimatedEpochEnd,
    ulong CurrentTick
);

// =====================================================
// EPOCH METADATA DTOs
// =====================================================

/// <summary>
/// Epoch metadata containing tick ranges and boundaries
/// </summary>
public record EpochMetaDto(
    uint Epoch,
    ulong InitialTick,
    ulong EndTick,
    ulong EndTickStartLogId,
    ulong EndTickEndLogId,
    bool IsComplete,
    DateTime UpdatedAt,
    ulong TickCount = 0,
    ulong EmptyTickCount = 0,
    ulong TxCount = 0,
    decimal TotalVolume = 0,
    ulong ActiveAddresses = 0,
    ulong TransferCount = 0,
    decimal QuTransferred = 0,
    DateTime? StartTime = null,
    DateTime? EndTime = null,
    ulong AssetTransferCount = 0,
    // Qubic puzzle-mining solution transactions submitted in the epoch
    // (input_type = 2, to_address = burn).
    ulong SolutionCount = 0
);

// =====================================================
// COMPUTOR/MINER FLOW TRACKING DTOs
// =====================================================

/// <summary>
/// Computor information for a specific epoch
/// </summary>
public record ComputorDto(
    uint Epoch,
    string Address,
    ushort Index,
    string? Label
);

/// <summary>
/// Computor list for an epoch
/// </summary>
public record ComputorListDto(
    uint Epoch,
    List<ComputorDto> Computors,
    int Count,
    DateTime? ImportedAt
);

/// <summary>
/// Individual flow hop in the money trail
/// </summary>
public record FlowHopDto(
    uint Epoch,
    ulong TickNumber,
    DateTime Timestamp,
    string TxHash,
    string SourceAddress,
    string? SourceLabel,
    string? SourceType,
    string DestAddress,
    string? DestLabel,
    string? DestType,
    decimal Amount,
    string OriginAddress,
    string OriginType,
    byte HopLevel
);

/// <summary>
/// Aggregated flow statistics for a snapshot window
/// </summary>
public record MinerFlowStatsDto(
    uint Epoch,
    DateTime SnapshotAt,
    ulong TickStart,
    ulong TickEnd,
    uint EmissionEpoch,
    decimal TotalEmission,
    ushort ComputorCount,
    decimal TotalOutflow,
    ulong OutflowTxCount,
    decimal FlowToExchangeDirect,
    decimal FlowToExchange1Hop,
    decimal FlowToExchange2Hop,
    decimal FlowToExchange3Plus,
    decimal FlowToExchangeTotal,
    ulong FlowToExchangeCount,
    decimal FlowToOther,
    decimal MinerNetPosition,
    decimal Hop1Volume,
    decimal Hop2Volume,
    decimal Hop3Volume,
    decimal Hop4PlusVolume
);

/// <summary>
/// Summary of miner flow statistics with history
/// </summary>
public record MinerFlowSummaryDto(
    MinerFlowStatsDto? Latest,
    List<MinerFlowStatsDto> History,
    decimal TotalEmissionTracked,
    decimal TotalFlowToExchange,
    decimal AverageExchangeFlowPercent
);

/// <summary>
/// Flow visualization node for Sankey/flow diagrams
/// </summary>
public record FlowVisualizationNodeDto(
    string Id,
    string Address,
    string? Label,
    string Type,
    decimal TotalInflow,
    decimal TotalOutflow,
    int Depth
);

/// <summary>
/// Flow visualization link between nodes
/// </summary>
public record FlowVisualizationLinkDto(
    string SourceId,
    string TargetId,
    decimal Amount,
    uint TransactionCount
);

/// <summary>
/// Complete flow visualization data for rendering Sankey diagrams
/// </summary>
public record FlowVisualizationDto(
    uint Epoch,
    ulong TickStart,
    ulong TickEnd,
    List<FlowVisualizationNodeDto> Nodes,
    List<FlowVisualizationLinkDto> Links,
    int MaxDepth,
    decimal TotalTrackedVolume
);

/// <summary>
/// Address to track for flow analysis (extensible for pools, miners, etc.)
/// </summary>
public record FlowTrackingAddressDto(
    string Address,
    string AddressType,
    uint Epoch,
    string? Label,
    bool Enabled
);

// =====================================================
// COMPUTOR EMISSIONS DTOs
// =====================================================

/// <summary>
/// Emission received by a specific computor at the end of an epoch
/// </summary>
public record ComputorEmissionDto(
    uint Epoch,
    ushort ComputorIndex,
    string Address,
    string? Label,
    decimal EmissionAmount,
    ulong EmissionTick,
    DateTime EmissionTimestamp
);

/// <summary>
/// Summary of emissions for an epoch
/// </summary>
public record EmissionSummaryDto(
    uint Epoch,
    ushort ComputorCount,
    decimal TotalEmission,
    ulong EmissionTick,
    DateTime ImportedAt
);

/// <summary>
/// Full emission data for an epoch with all computor emissions
/// </summary>
public record EpochEmissionDto(
    uint Epoch,
    ushort ComputorCount,
    decimal TotalEmission,
    ulong EmissionTick,
    DateTime? ImportedAt,
    List<ComputorEmissionDto> Emissions
);

// =====================================================
// EMPTY TICK STATS DTOs
// =====================================================

/// <summary>
/// Empty tick count for a single computor in an epoch
/// </summary>
public record ComputorEmptyTickDto(
    ushort ComputorIndex,
    string Address,
    string? Label,
    uint EmptyTickCount,
    uint TotalTickCount
);

/// <summary>
/// Empty tick statistics for an entire epoch, broken down per computor
/// </summary>
public record EpochEmptyTickStatsDto(
    uint Epoch,
    uint TotalEmptyTicks,
    uint TotalTicks,
    List<ComputorEmptyTickDto> Computors
);

// =====================================================
// FLOW TRACKING STATE DTOs
// =====================================================

/// <summary>
/// Represents the tracking state of an address for flow analysis.
/// Used to continue tracking across tick windows until funds reach exchanges.
/// </summary>
public record FlowTrackingStateDto(
    uint EmissionEpoch,
    string Address,
    string AddressType,      // 'computor' or 'intermediary'
    string OriginAddress,    // Original computor this flow came from
    decimal ReceivedAmount,  // Total amount received
    decimal SentAmount,      // Total amount sent out
    decimal PendingAmount,   // Amount still to trace (received - sent)
    byte HopLevel,           // Current hop level (1 = computor)
    ulong LastTick,          // Last tick processed for this address
    bool IsTerminal,         // True if this is an exchange
    bool IsComplete          // True if all funds have been traced
);

/// <summary>
/// Update to apply to tracking state after processing a tick window.
/// </summary>
public record FlowTrackingUpdateDto(
    string Address,
    string AddressType,
    string OriginAddress,
    decimal ReceivedAmount,
    decimal SentAmount,
    decimal PendingAmount,
    byte HopLevel,
    bool IsTerminal,
    bool IsComplete
);

// =====================================================
// WHALE ALERT DTOs
// =====================================================

/// <summary>
/// Large transfer alert entry
/// </summary>
public record WhaleAlertDto(
    ulong TickNumber,
    uint Epoch,
    string TxHash,
    string SourceAddress,
    string? SourceLabel,
    string? SourceType,
    string DestAddress,
    string? DestLabel,
    string? DestType,
    decimal Amount,
    string AmountFormatted,
    DateTime Timestamp
);

// =====================================================
// TRANSACTION GRAPH DTOs
// =====================================================

/// <summary>
/// Graph node representing an address
/// </summary>
public record GraphNodeDto(
    string Address,
    string? Label,
    string? Type,
    decimal TotalVolume,
    int Depth
);

/// <summary>
/// Graph link between two addresses
/// </summary>
public record GraphLinkDto(
    string Source,
    string Target,
    decimal Amount,
    uint TxCount
);

/// <summary>
/// Transaction graph for visualization
/// </summary>
public record TransactionGraphDto(
    List<GraphNodeDto> Nodes,
    List<GraphLinkDto> Links
);

// =====================================================
// QEARN STATS DTOs
// =====================================================

/// <summary>
/// Qearn statistics per epoch: burns, deposits (inputs), payouts (outputs)
/// Yield = TotalOutput - TotalInput + TotalBurned
/// </summary>
public record QearnEpochStatsDto(
    uint Epoch,
    ulong TotalBurned,
    ulong BurnCount,
    ulong TotalInput,
    ulong InputCount,
    ulong TotalOutput,
    ulong OutputCount,
    ulong UniqueLockers,
    ulong UniqueUnlockers
);

/// <summary>
/// Qearn overall statistics with per-epoch breakdown
/// </summary>
public record QearnStatsDto(
    List<QearnEpochStatsDto> Epochs,
    ulong AllTimeTotalBurned,
    ulong AllTimeTotalInput,
    ulong AllTimeTotalOutput
);

/// <summary>
/// Result of flow validation/sanity check for an emission epoch.
/// </summary>
public record FlowValidationResult(
    uint EmissionEpoch,
    bool IsValid,
    decimal TotalEmission,
    decimal ComputorReceivedTotal,
    decimal TotalPending,
    decimal TotalTerminal,
    decimal DiscrepancyAmount,
    List<string> Errors,
    List<string> Warnings
);

// =====================================================
// CCF (Computor Controlled Fund) DTOs
// =====================================================

/// <summary>
/// CCF one-time transfer record (persisted from contract polling).
/// </summary>
public record CcfTransferDto(
    string Destination,
    string Url,
    long Amount,
    uint Tick,
    uint Epoch,
    bool Success
);

/// <summary>
/// CCF regular/subscription payment record (persisted from contract polling).
/// </summary>
public record CcfRegularPaymentDto(
    string Destination,
    string Url,
    long Amount,
    uint Tick,
    uint Epoch,
    int PeriodIndex,
    bool Success
);

/// <summary>
/// CCF proposal with voting results.
/// </summary>
public record CcfProposalDto(
    ushort ProposalIndex,
    string ProposerAddress,
    string Url,
    ushort ProposalType,
    uint ProposalTick,
    ushort Epoch,
    /// <summary>Transfer destination (for transfer proposals).</summary>
    string? TransferDestination,
    /// <summary>Transfer amount (for transfer proposals).</summary>
    long? TransferAmount,
    /// <summary>Total votes authorized (676 computors).</summary>
    int TotalVotesAuthorized,
    /// <summary>Total votes actually cast.</summary>
    int TotalVotesCast,
    /// <summary>Votes for option 0 (No).</summary>
    int NoVotes,
    /// <summary>Votes for option 1 (Yes).</summary>
    int YesVotes,
    bool Passed,
    bool IsActive
);

/// <summary>
/// CCF active subscription info.
/// </summary>
public record CcfSubscriptionDto(
    string Destination,
    string Url,
    long AmountPerPeriod,
    int NumberOfPeriods,
    int CurrentPeriod,
    byte WeeksPerPeriod,
    uint StartEpoch
);

/// <summary>
/// CCF spending aggregated per epoch.
/// </summary>
public record CcfEpochSpendingDto(
    uint Epoch,
    long TotalSpent,
    int TransferCount
);

/// <summary>
/// Full CCF dashboard stats combining persisted transfers, live proposals, and subscriptions.
/// </summary>
public record CcfStatsDto(
    List<CcfProposalDto> ActiveProposals,
    List<CcfProposalDto> PastProposals,
    List<CcfTransferDto> Transfers,
    List<CcfRegularPaymentDto> RegularPayments,
    List<CcfSubscriptionDto> ActiveSubscriptions,
    long TotalSpent,
    int TotalTransferCount,
    uint ProposalFee,
    List<CcfEpochSpendingDto> SpendingByEpoch
);

public record ComputorRevenueEntryDto(
    ushort ComputorIndex,
    string Address,
    string? Label,

    // V1 inputs (kept for back-compat / divergence monitoring).
    // TxScore is the legacy per-computor sum at (tick % 676).
    // VoteScore is no longer used in the formula under V2 — kept as a metric.
    ulong TxScore,
    ulong VoteScore,
    ulong MiningScore,

    // V2 inputs (sliding-window TX + oracle revenue points).
    ulong SlidingWindowTxScore,
    ulong OracleScore,

    // Factors [0..S=1024].
    ulong TxFactor,
    ulong VoteFactor,
    ulong OracleFactor,
    ulong MiningFactor,

    // V2 combined-mandatory factor M = (17·tx + 3·oracle) / 20.
    ulong CombinedMandatoryFactor,

    // Revenue values.
    long RevenueV1,    // legacy: tx × vote × mining
    long RevenueV2,    // V2 additive bonus formula
    int RevenueFormula, // 1 (V1), 2 (V2), or 3 (multi-dim) — which formula contributed to Revenue
    long Revenue,      // active revenue (multi-dim ≥218, else V2 ≥209, else V1)

    // Multi-dimension inputs (qubic v1.296.0). Default 0 for pre-218 epochs / pre-multi-dim records.
    ulong MultiDimTxScore = 0,        // accumulated asymmetric-L2 TX score
    ulong MultiDimTxFactor = 0,       // [0..S]
    ulong MultiDimDogeRootScaled = 0, // [0..S] = ISqrt(dogeFactor·S), the √DOGE term
    long RevenueMultiDim = 0,         // multi-dim revenue

    // Owner label (e.g. "minerlab", "EPNH") sourced from fattydoge revenue
    // tracker via computor_ownership join at query time. Null if unknown.
    string? Owner = null
);

public record ComputorRevenueDto(
    uint Epoch,
    int ComputorCount,
    long IssuanceRate,
    ulong TxQuorumScore,
    ulong VoteQuorumScore,
    ulong OracleQuorumScore,
    ulong MiningQuorumScore,
    int ActiveFormula,                  // 1 (V1), 2 (V2), or 3 (multi-dim)
    long TotalComputorRevenue,
    long ArbRevenue,
    ComputorRevenueEntryDto[] Computors,
    ulong DataTick = 0,                  // highest indexed tick this snapshot was computed against
    DateTime? ComputedAt = null,         // when the snapshot was computed (= row created_at)
    // True when the DOGE/custom-mining pipeline has stopped contributing (no
    // mining shares submitted for the whole epoch). Mirrors core's
    // REVENUE_DOGE_DISABLED compile-time switch (revenue.h:18): when set,
    // dogeFactor is forced to SCALE for all computors so mining doesn't
    // differentiate revenue. Frontend uses this to hide/grey the mining %
    // columns instead of showing a sea of zeros.
    bool MiningDisabled = false
);

public record ComputorRevenueSimulationRequest(
    uint Epoch,
    ulong? TxTick = null,
    ulong? VoteTick = null,
    ulong? MiningTick = null
);

public record RevenueTickHeightsDto(
    ulong NetworkTick,
    ulong TxTick,
    ulong VoteTick,
    ulong MiningTick
);

public record RevenueOverviewDto(
    long Minimum,
    long Maximum,
    long Average,
    double AveragePercent
);

public record FailedPacketDto(
    ulong TickNumber,
    string TxHash,
    string FromAddress,
    int ComputorIndex,
    string Reason
);

public record RevenueCalculationStatsDto(
    int TxTicksProcessed,
    int VotePacketsProcessed,
    int VotePacketsSkippedSize,
    int VotePacketsSkippedDuplicate,
    int VotePacketsSkippedValidation,
    List<FailedPacketDto> VoteFailedExamples,
    int MiningPacketsProcessed,
    int MiningPacketsSkippedSize,
    int MiningPacketsSkippedDuplicate,
    int MiningPacketsSkippedValidation,
    List<FailedPacketDto> MiningFailedExamples
);

public record ComputorRevenueSimulationDto(
    uint Epoch,
    int ComputorCount,
    long IssuanceRate,
    RevenueTickHeightsDto TickHeights,
    ulong TxQuorumScore,
    ulong VoteQuorumScore,
    ulong OracleQuorumScore,
    ulong MiningQuorumScore,
    int ActiveFormula,
    RevenueOverviewDto Overview,
    RevenueCalculationStatsDto CalculationStats,
    long TotalComputorRevenue,
    long ArbRevenue,
    ComputorRevenueEntryDto[] Computors
);

// Tick vote snapshots
public record TickVoteWindowDto(
    ulong Tick,
    ulong MinVotes,
    ulong MaxVotes,
    ulong AvgVotes,
    ulong MedianVotes,
    ulong QuorumThreshold
);

public record TickVoteComputorWindowDto(
    ulong Tick,
    ulong AccumulatedVotes
);

public record TickVotesResponseDto(
    uint Epoch,
    int? ComputorIndex,
    List<TickVoteWindowDto>? Summary,
    List<TickVoteComputorWindowDto>? ComputorVotes
);

public record TickVoteCompareEntryDto(
    int ComputorIndex,
    List<TickVoteComputorWindowDto> Votes
);

public record TickVoteCompareResponseDto(
    uint Epoch,
    List<int> Indices,
    List<ulong> Ticks,
    List<TickVoteCompareEntryDto> Computors,
    List<TickVoteComputorWindowDto> Sum
);

// Execution fee reports
public record ExecutionFeePhaseSummaryDto(
    uint PhaseNumber,
    ulong PhaseTick,
    DateTime? PhaseTimestamp,
    ushort ContractIndex,
    ulong MinFee,
    ulong MaxFee,
    ulong AvgFee,
    ulong MedianFee,
    ulong AgreedFee,    // 2/3 ascending percentile (the value the network actually deducts)
    int ReportCount,
    List<ExecutionFeeContractEntryDto>? Reports = null  // populated only on phase detail endpoint
);

public record ExecutionFeeContractEntryDto(
    ushort ComputorIndex,
    ulong ReportedFee,
    string? TxHash = null
);

public record ExecutionFeeContractPhaseDto(
    uint PhaseNumber,
    ulong PhaseTick,
    DateTime? PhaseTimestamp,
    ulong AgreedFee,
    List<ExecutionFeeContractEntryDto> Reports
);

public record ExecutionFeeContractResponseDto(
    uint Epoch,
    ushort ContractIndex,
    List<ExecutionFeeContractPhaseDto> Phases
);

public record ExecutionFeePhaseDetailDto(
    uint Epoch,
    uint PhaseNumber,
    ulong PhaseTick,
    List<ExecutionFeePhaseSummaryDto> Contracts,
    List<PhaseInputTypeCountDto>? TxCountsByInputType = null
);

public record PhaseInputTypeCountDto(
    int InputType,
    long TotalCount,
    long ExecutedCount,
    // Destination address — combined with InputType, this identifies the actual
    // contract procedure being invoked. Same lookup as the tx-list filters.
    string ToAddress = ""
);

// ── Oracle revenue analytics ──────────────────────────────────────────

public record OracleComputorEntryDto(
    int ComputorIndex,
    long Commits,
    long Reveals,
    long EstimatedPoints,
    // V2 oracle revenue factor in [0..1024]. 1024 = at or above rank-451 quorum,
    // 0 = no in-quorum commits, otherwise proportional. Mirrors qubic core's
    // ComputeRevFactor (revenue.h, PR #829) and qli-manager's RevenueV2Calculator.
    uint OracleFactor,
    double AvgTickOffset,
    long Participations
);

public record OracleEpochSummaryDto(
    uint Epoch,
    long TotalQueries,
    long TotalCommits,
    long TotalReveals,
    bool DataFromAggregates,
    List<OracleComputorEntryDto> Computors
);

public record OracleQueryListEntryDto(
    // Serialized as a JSON string — values exceed JS Number.MAX_SAFE_INTEGER (~2^53)
    // because queryId = (tick << 31) | txIndex, and tick alone is already in the tens of millions.
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString)] ulong QueryId,
    ulong FirstCommitTick,
    ulong LastCommitTick,
    ulong QuorumCutoffTick,
    long TotalCommits,
    long TotalReveals,
    long CommitsInQuorum,
    long UniqueCommittors
);

public record OracleQueryListDto(
    uint Epoch,
    long TotalCount,
    bool DataFromAggregates,
    List<OracleQueryListEntryDto> Items
);

public record OracleQueryComputorEntryDto(
    int ComputorIndex,
    ulong? CommitTick,
    ulong? RevealTick,
    int? Rank,           // 1-based rank by commit tick (null if no commit)
    bool IsInQuorum,     // true if commit tick <= quorum_cutoff_tick (or quorum not reached)
    long? TicksAfterFirst,
    string? CommitTxHash
);

public record OracleQueryTickHistogramDto(
    ulong Tick,
    long CommitCount,
    long CumulativeCount
);

public record OracleQueryOriginatingTxDto(
    string Hash,
    ulong TickNumber,
    string FromAddress,
    string ToAddress,
    ulong Amount,
    string InputData,        // hex; the actual query payload
    DateTime Timestamp,
    bool Executed
);

public record OracleQueryReplyDigestEntryDto(
    string Digest,
    long Count
);

// The actual revealed answer (cleartext) — the reveal tx's input_data after the
// 8-byte queryId prefix. Grouped by hex payload across all reveals so we can see
// the consensus answer and any disagreement.
public record OracleQueryRevealedAnswerDto(
    string AnswerHex,
    int LengthBytes,
    long ComputorCount
);

public record OracleQueryDetailDto(
    uint Epoch,
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString)] ulong QueryId,
    ulong FirstCommitTick,
    ulong LastCommitTick,
    ulong QuorumCutoffTick,
    long TotalCommits,
    long TotalReveals,
    long CommitsInQuorum,
    bool RawEventsAvailable,    // false if events have been pruned for this epoch
    List<OracleQueryTickHistogramDto> TickHistogram,
    List<OracleQueryComputorEntryDto> Computors,
    // Candidates for the originating query tx (input_type=10 at the encoded tick).
    // Multiple candidates if more than one oracle query was published in the same tick.
    List<OracleQueryOriginatingTxDto> OriginatingTxCandidates,
    // Distribution of reply_digest values across commits (top 5). The dominant one
    // is the network's consensus commitment hash. Null if no commit data.
    List<OracleQueryReplyDigestEntryDto>? CommitDigestDistribution,
    // Distribution of stored reply_digest values for reveals (kept for compat —
    // currently always empty because the ingestion service doesn't extract it).
    List<OracleQueryReplyDigestEntryDto>? RevealDigestDistribution,
    // The actual revealed answers (top 5). Empty if reveal txs aren't in the
    // transactions table (e.g., already pruned).
    List<OracleQueryRevealedAnswerDto>? RevealedAnswers
);

public record OracleComputorQueryEntryDto(
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString)] ulong QueryId,
    ulong CommitTick,
    DateTime CommitTimestamp,
    int Rank,
    bool IsInQuorum,
    long TicksAfterFirst
);

public record OracleComputorProfileDto(
    uint Epoch,
    int ComputorIndex,
    long Commits,
    long Reveals,
    long EstimatedPoints,
    // V2 oracle revenue factor in [0..1024] for this computor relative to all 676.
    uint OracleFactor,
    // Quorum score = rank-451 estimated_points across the epoch (0 if fewer than 451 non-zero).
    long QuorumScore,
    double AvgTickOffset,
    long Participations,
    bool RawEventsAvailable,
    long TotalQueries,
    List<OracleComputorQueryEntryDto> Queries
);

// ── Contract reserve history ──────────────────────────────────────────

public record ContractReserveSampleDto(
    DateTime Timestamp,
    decimal Balance
);

public record ContractReserveHistoryDto(
    string Address,
    int? ContractIndex,
    string? Label,
    int DaysRequested,
    int SampleCount,
    decimal CurrentBalance,
    // Burn rate over the requested window: (oldestSample - newestSample) / window
    // Negative means reserve is growing. QU per day.
    decimal BurnRatePerDay,
    // Estimated runway in days if the burn rate stays constant. Null if reserve
    // is growing or window has insufficient data.
    double? EstimatedRunwayDays,
    List<ContractReserveSampleDto> Samples
);

// ── Tax report ────────────────────────────────────────────────────────

public record TaxReportTransferDto(
    DateTime Timestamp,
    ulong TickNumber,
    uint Epoch,
    string? TxHash,
    string Direction,              // "in" or "out"
    string Counterparty,
    string? CounterpartyLabel,     // address-bundle label if known
    long Amount,                   // QU
    long RunningBalance,           // QU at this point in time
    byte LogType,
    string LogTypeName
);

public record TaxReportMonthDto(
    int Month,                     // 1..12
    string MonthName,              // "January", ...
    long OpeningBalance,
    long ClosingBalance,
    long TotalIn,
    long TotalOut,
    int InboundCount,
    int OutboundCount,
    int NetCount,
    long NetChange                 // ClosingBalance - OpeningBalance (== TotalIn - TotalOut)
);

public record TaxReportDto(
    string Address,
    string? AddressLabel,
    int Year,
    DateTime PeriodStart,
    DateTime PeriodEnd,
    long OpeningBalance,           // balance at PeriodStart
    long ClosingBalance,           // balance at PeriodEnd
    long TotalIn,                  // sum of inbound QU during the year
    long TotalOut,                 // sum of outbound QU during the year
    int InboundCount,
    int OutboundCount,
    int TotalCount,
    long NetChange,                // ClosingBalance - OpeningBalance
    bool Truncated,                // true if we hit the per-year transfer cap
    int MaxTransfers,              // the cap that was applied
    List<TaxReportMonthDto> Months,
    List<TaxReportTransferDto> Transfers
);

// ─── Oracle KP forgery leaderboard ─────────────────────────────────────────
// A "forgery" is a commit that matched the eventual reveal's digest but whose
// knowledge_proof can't be reproduced from the revealed reply. The protocol
// drops these silently (no revenue point), but it's direct evidence of an
// attempted cheat — the committor copied the digest from a peer without
// actually knowing the reply data.

public record OracleForgeryComputorEntryDto(
    ushort ComputorIndex,
    string? Address,
    string? Label,
    long ForgeryCount,                  // total forgery attempts in the range
    long ForgeryQueries,                // distinct queries forged on
    long TotalCommits,                  // total commits across the range (from oracle_computor_summary)
    double ForgeryRate                  // ForgeryCount / TotalCommits (0..1)
);

public record OracleForgeryLeaderboardDto(
    uint EpochFrom,
    uint EpochTo,
    long TotalForgeries,
    long TotalQueriesVerified,
    long TotalQueriesWithForgeries,
    List<OracleForgeryComputorEntryDto> Computors
);

public record OracleForgeryDetailDto(
    uint Epoch,
    ulong QueryId,
    ushort ComputorIndex,
    string? Address,
    string? Label,
    string CommittedDigest,
    string CommittedKp,
    string ExpectedKp,
    ulong TickNumber,
    DateTime DetectedAt
);

// ─── Owner-based aggregations ──────────────────────────────────────────────
// Computors are grouped by their `owner` label (e.g. "minerlab", "EPNH").
// We surface owner-level revenue + DOGE participation so concentration and
// per-operator performance are visible in one place.

public record ComputorOwnerEntryDto(
    string Owner,
    int ComputorCount,
    long TotalRevenue,
    double AvgRevenue,
    long MaxRevenue,
    long MinRevenue,
    // DOGE participation: mining factor is the scaled merged-mining contribution
    // per computor. AvgDogeFactor in [0..1024]; non-zero means the owner's
    // computors are submitting DOGE shares. RootScaled is the √DOGE term used
    // by the multi-dim formula (also [0..1024], present from epoch 218+).
    double AvgMiningFactor,
    double AvgDogeRootScaled,
    int ComputorsWithDogeMining,        // count with mining_factor > 0

    // DOGE merged-mining points (custom-mining shares) summed across this
    // owner's computors. For pre-V2 epochs this would be XMR points instead.
    ulong DogePoints,
    // Percentage share of total network DOGE points (0..100). Lets you compare
    // owner participation: e.g. minerlab 40%, qli 60%.
    double DogeParticipationPercent,

    // Qubic mining — count of solution transactions (input_type=2) with
    // to_address matching one of the owner's computors. This is the original
    // puzzle-solution stream, distinct from DOGE merged-mining.
    ulong QubicSolutions,
    double QubicSolutionsPercent,

    ushort[] ComputorIndices            // slot indices owned by this owner
);

public record ComputorRevenueByOwnerDto(
    uint Epoch,
    int OwnerCount,
    int ComputorsWithOwner,
    int ComputorsWithoutOwner,
    long TotalAttributedRevenue,
    // Sum of mining points across ALL 676 computors — the denominator for
    // every owner's DogeParticipationPercent. Zero if no DOGE mining happened
    // yet for the epoch (then all percentages are 0).
    ulong TotalDogePoints,
    // Sum of all input_type=2 transactions in the epoch — the denominator
    // for every owner's QubicSolutionsPercent.
    ulong TotalQubicSolutions,
    ComputorOwnerEntryDto[] Owners
);

public record OwnerComputorDto(
    ushort ComputorIndex,
    string Address,
    long Revenue,
    ulong MiningFactor,
    ulong MultiDimDogeRootScaled,
    ulong DogePoints,                   // DOGE shares
    ulong QubicSolutions                // input_type=2 solution txs to this address
);

public record OwnerDetailDto(
    uint Epoch,
    string Owner,
    int ComputorCount,
    long TotalRevenue,
    double AvgRevenue,
    OwnerComputorDto[] Computors
);

// ── Proposals analytics (GQMPROP + CCF) ────────────────────────────────

/// <summary>
/// A proposal as decoded from a SetProposal transaction, plus its epoch-close tally
/// (from proposal_results when the epoch is closed; live tally when it isn't).
/// </summary>
public record ProposalSummaryDto(
    uint Epoch,
    int ContractIndex,        // 6=GQMPROP, 8=CCF
    string ContractName,      // "GQMPROP" | "CCF"
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString)] ulong ProposalTick,
    int ProposalIndex,        // 0..N or 0xffff if unknown
    int ProposalType,
    int ProposalClass,        // 0x0000..0x0400
    string ProposalClassName, // "GeneralOptions" | "Transfer" | ...
    int OptionCount,
    string ProposerIdentity,
    string? ProposerOwner,    // enriched from computor_ownership
    string Url,
    DateTime ProposalTime,
    string TxHash,
    // Revision/lifecycle metadata — this proposal shown as its latest state,
    // but proposers can edit and cancel their slot with subsequent SetProposal txs.
    bool IsCancelled,         // latest state is a slot-clear (payload epoch=0)
    int RevisionCount,        // total SetProposal txs by this proposer this epoch (>=1)
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString)] ulong FirstProposalTick,
    DateTime FirstProposalTime,
    // Decoded payload — only relevant fields populated per class
    string? TransferDestination,
    string? TransferDestinationLabel,     // human label from bundle if known
    long[] TransferAmounts,               // in qus (CCF) or millionths (GQMPROP)
    int TransferInEpochTargetEpoch,
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString)] ulong VariableId,
    long[] VariableValues,
    long VariableScalarMin,
    long VariableScalarMax,
    long VariableScalarProposed,
    bool IsSubscription,
    int SubscriptionWeeksPerPeriod,
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString)] ulong SubscriptionAmountPerPeriod,
    long SubscriptionNumberOfPeriods,
    long SubscriptionStartEpoch,
    // Result
    ProposalResultDto? Result
);

public record ProposalResultDto(
    long TotalAuthorized,
    long TotalCasted,
    long[] OptionCounts,
    long YesCount,
    long NoCount,
    int? WinningOption,       // null if no winner
    bool ThresholdMet,
    bool IsCommitted,
    bool TransferVerified,
    string? TransferVerificationTx,
    // For open epochs the result is a "live tally", not persisted
    bool IsLiveTally
);

public record ProposalListDto(
    uint Epoch,
    long TotalCount,
    List<ProposalSummaryDto> Items
);

/// <summary>
/// One vote row as displayed on the detail page. `TimestampBucket` is a coarse
/// hourly bucket the frontend uses for clustering; we send the exact timestamp
/// too so the client can re-bucket.
/// </summary>
public record ProposalVoteDto(
    string VoterIdentity,
    int? ComputorIndex,
    string? Owner,
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString)] ulong TickNumber,
    DateTime Timestamp,
    long VoteValue,
    bool IsWithdraw,
    int Option,
    string TxHash
);

/// <summary>
/// Bucketed histogram of vote arrivals for the clustering chart.
/// </summary>
public record ProposalVoteTimeBucketDto(
    DateTime BucketStart,     // hour-aligned UTC
    int TotalVotes,
    int[] OptionCounts        // parallel to overall option indices
);

/// <summary>
/// Owner × option matrix cell (aggregated votes).
/// </summary>
public record ProposalOwnerMatrixCellDto(
    string Owner,
    int ComputorCount,        // computors this owner controls this epoch
    int[] OptionCounts,       // votes per option
    int NotVoted,             // computors owned but didn't cast
    int Withdrawn             // owned computors that voted then withdrew
);

public record ProposalOwnerMatrixDto(
    List<ProposalOwnerMatrixCellDto> Rows,
    int OptionCount           // for parallel columns
);

public record ProposalDetailDto(
    ProposalSummaryDto Summary,
    List<ProposalVoteDto> Votes,
    List<ProposalVoteTimeBucketDto> Timeline,
    ProposalOwnerMatrixDto OwnerMatrix
);

public record ProposalsEpochsDto(
    List<uint> Epochs
);
