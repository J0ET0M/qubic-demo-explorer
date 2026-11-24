export const useApi = () => {
  const config = useRuntimeConfig()

  // Use server-side URL during SSR, client-side URL in browser
  const getBaseUrl = () => {
    if (import.meta.server) {
      // Server-side: use internal Docker network URL
      return config.apiUrl || 'http://api:8080'
    }
    // Client-side: use public URL (empty = same origin, goes through nginx)
    return config.public.apiUrl || ''
  }

  const fetchApi = async <T>(
    endpoint: string,
    options: RequestInit = {}
  ): Promise<T> => {
    const baseUrl = getBaseUrl()
    const response = await fetch(`${baseUrl}${endpoint}`, {
      ...options,
      headers: {
        'Content-Type': 'application/json',
        ...options.headers,
      },
    })

    if (!response.ok) {
      throw new Error(`API error: ${response.status}`)
    }

    return response.json()
  }

  // Ticks
  const getTicks = (page = 1, limit = 20) =>
    fetchApi<PaginatedResponse<TickDto>>(`/api/ticks?page=${page}&limit=${limit}`)

  const getTick = (tickNumber: number) =>
    fetchApi<TickDetailDto>(`/api/ticks/${tickNumber}`)

  const getTickTransactions = (tickNumber: number, page = 1, limit = 20, options?: {
    address?: string
    direction?: 'from' | 'to'
    minAmount?: number
    executed?: boolean
    inputType?: number
    toAddress?: string
    coreOnly?: boolean
  }) => {
    const params = new URLSearchParams({ page: String(page), limit: String(limit) })
    if (options?.address) params.set('address', options.address)
    if (options?.direction) params.set('direction', options.direction)
    if (options?.minAmount !== undefined) params.set('minAmount', String(options.minAmount))
    if (options?.executed !== undefined) params.set('executed', String(options.executed))
    if (options?.inputType !== undefined) params.set('inputType', String(options.inputType))
    if (options?.toAddress) params.set('toAddress', options.toAddress)
    if (options?.coreOnly) params.set('coreOnly', 'true')
    return fetchApi<PaginatedResponse<TransactionDto>>(`/api/ticks/${tickNumber}/transactions?${params}`)
  }

  const getTickLogs = (tickNumber: number, page = 1, limit = 20, options?: {
    fromAddress?: string
    toAddress?: string
    type?: number
    minAmount?: number
  }) => {
    const params = new URLSearchParams({ page: String(page), limit: String(limit) })
    if (options?.fromAddress) params.set('fromAddress', options.fromAddress)
    if (options?.toAddress) params.set('toAddress', options.toAddress)
    if (options?.type !== undefined) params.set('type', String(options.type))
    if (options?.minAmount !== undefined) params.set('minAmount', String(options.minAmount))
    return fetchApi<PaginatedResponse<TransferDto>>(`/api/ticks/${tickNumber}/logs?${params}`)
  }

  // Transactions
  const getTransactions = (page = 1, limit = 20, options?: {
    address?: string
    direction?: 'from' | 'to'
    minAmount?: number
    executed?: boolean
    inputType?: number
    toAddress?: string
    coreOnly?: boolean
  }) => {
    const params = new URLSearchParams({ page: String(page), limit: String(limit) })
    if (options?.address) params.set('address', options.address)
    if (options?.direction) params.set('direction', options.direction)
    if (options?.minAmount !== undefined) params.set('minAmount', String(options.minAmount))
    if (options?.executed !== undefined) params.set('executed', String(options.executed))
    if (options?.inputType !== undefined) params.set('inputType', String(options.inputType))
    if (options?.toAddress) params.set('toAddress', options.toAddress)
    if (options?.coreOnly) params.set('coreOnly', 'true')
    return fetchApi<PaginatedResponse<TransactionDto>>(`/api/transactions?${params}`)
  }

  const getTransaction = (hash: string) =>
    fetchApi<TransactionDetailDto | SpecialTransactionDto>(`/api/transactions/${hash}`)

  // Transfers
  const getTransfers = (page = 1, limit = 20, options?: {
    fromAddress?: string
    toAddress?: string
    type?: number
    types?: number[]
    minAmount?: number
  }) => {
    const params = new URLSearchParams({ page: String(page), limit: String(limit) })
    if (options?.fromAddress) params.set('fromAddress', options.fromAddress)
    if (options?.toAddress) params.set('toAddress', options.toAddress)
    if (options?.type !== undefined) params.set('type', String(options.type))
    if (options?.types && options.types.length > 0) params.set('types', options.types.join(','))
    if (options?.minAmount !== undefined) params.set('minAmount', String(options.minAmount))
    return fetchApi<PaginatedResponse<TransferDto>>(`/api/transfers?${params}`)
  }

  // Address
  const getAddress = (address: string) =>
    fetchApi<AddressDto>(`/api/address/${address}`)

  const getAddressTransactions = (address: string, page = 1, limit = 20, options?: {
    direction?: 'from' | 'to'
    minAmount?: number
    executed?: boolean
  }) => {
    const params = new URLSearchParams({ page: String(page), limit: String(limit) })
    if (options?.direction) params.set('direction', options.direction)
    if (options?.minAmount !== undefined) params.set('minAmount', String(options.minAmount))
    if (options?.executed !== undefined) params.set('executed', String(options.executed))
    return fetchApi<PaginatedResponse<TransactionDto>>(`/api/address/${address}/transactions?${params}`)
  }

  const getAddressTransfers = (address: string, page = 1, limit = 20, options?: {
    fromAddress?: string
    toAddress?: string
    type?: number
    minAmount?: number
  }) => {
    const params = new URLSearchParams({ page: String(page), limit: String(limit) })
    if (options?.fromAddress) params.set('fromAddress', options.fromAddress)
    if (options?.toAddress) params.set('toAddress', options.toAddress)
    if (options?.type !== undefined) params.set('type', String(options.type))
    if (options?.minAmount !== undefined) params.set('minAmount', String(options.minAmount))
    return fetchApi<PaginatedResponse<TransferDto>>(`/api/address/${address}/transfers?${params}`)
  }

  // Search
  const search = (query: string) =>
    fetchApi<SearchResponse>(`/api/search?q=${encodeURIComponent(query)}`)

  // Stats
  const getStats = () =>
    fetchApi<NetworkStatsDto>('/api/stats')

  const getTxVolumeChart = (period: 'day' | 'week' | 'month' = 'week') =>
    fetchApi<ChartDataPointDto[]>(`/api/stats/chart/tx-volume?period=${period}`)

  // Epochs
  const getEpochs = (limit = 50) =>
    fetchApi<EpochSummaryDto[]>(`/api/epoch?limit=${limit}`)

  const getEpoch = (epoch: number) =>
    fetchApi<EpochStatsDto>(`/api/epoch/${epoch}`)

  const getEpochTransfersByType = (epoch: number) =>
    fetchApi<EpochTransferByTypeDto[]>(`/api/epoch/${epoch}/transfers-by-type`)

  const getEpochRewards = (epoch: number) =>
    fetchApi<EpochRewardSummaryDto>(`/api/epoch/${epoch}/rewards`)

  const getEpochEmptyTicks = (epoch: number) =>
    fetchApi<EpochEmptyTickStatsDto>(`/api/epoch/${epoch}/empty-ticks`)

  // Epoch Metadata
  const getEpochMeta = (epoch: number) =>
    fetchApi<EpochMetaDto>(`/api/epoch/${epoch}/meta`)

  const getAllEpochMeta = (limit = 100) =>
    fetchApi<EpochMetaDto[]>(`/api/epoch/meta?limit=${limit}`)

  const getCurrentEpochMeta = () =>
    fetchApi<EpochMetaDto>(`/api/epoch/meta/current`)

  const upsertEpochMeta = (epoch: number, data: {
    initialTick: number
    endTick?: number
    endTickStartLogId?: number
    endTickEndLogId?: number
  }) =>
    fetchApi<{ success: boolean; epoch: number }>(`/api/epoch/${epoch}/meta`, {
      method: 'POST',
      body: JSON.stringify(data),
    })

  // Address Rewards
  const getAddressRewards = (address: string, page = 1, limit = 20) =>
    fetchApi<ContractRewardHistoryDto>(`/api/address/${address}/rewards?page=${page}&limit=${limit}`)

  // Address Labels
  const getAddressLabel = (address: string) =>
    fetchApi<AddressLabelDto>(`/api/labels/${address}`)

  const getAddressLabels = (addresses: string[]) =>
    fetchApi<AddressLabelDto[]>(`/api/labels/batch`, {
      method: 'POST',
      body: JSON.stringify(addresses),
    })

  const getAllKnownAddresses = (type?: string) => {
    const params = type ? `?type=${type}` : ''
    return fetchApi<KnownAddressDto[]>(`/api/labels${params}`)
  }

  const getLabelStats = () =>
    fetchApi<LabelStatsDto>('/api/labels/stats')

  const getProcedureName = (contractAddress: string, inputType: number) =>
    fetchApi<ProcedureLookupDto>(`/api/labels/procedure/${contractAddress}/${inputType}`)

  // Analytics
  const getTopAddresses = (limit = 20, epoch?: number) => {
    const params = new URLSearchParams({ limit: String(limit) })
    if (epoch !== undefined) params.set('epoch', String(epoch))
    return fetchApi<TopAddressDto[]>(`/api/stats/top-addresses?${params}`)
  }

  const getSmartContractUsage = (epoch?: number) => {
    const params = epoch !== undefined ? `?epoch=${epoch}` : ''
    return fetchApi<SmartContractUsageDto[]>(`/api/stats/smart-contract-usage${params}`)
  }

  const getAddressActivityRange = (address: string) =>
    fetchApi<AddressActivityRangeDto>(`/api/address/${address}/activity-range`)

  const getAddressLedger = (address: string, epoch?: number) => {
    const params = epoch ? `?epoch=${epoch}` : ''
    return fetchApi<AddressLedgerDto>(`/api/address/${address}/ledger${params}`)
  }

  const getAddressFlow = (address: string, limit = 10) =>
    fetchApi<AddressFlowDto>(`/api/address/${address}/flow?limit=${limit}`)

  // Contract reserve (QU balance) history — populated by analytics snapshots.
  const getContractReserveHistory = (address: string, days = 7) =>
    fetchApi<ContractReserveHistoryDto>(`/api/address/${address}/reserve-history?days=${days}`)

  // Tax report for an address (per year): monthly buckets + full transfer list
  const getAddressTaxReport = (address: string, year: number, maxTransfers = 20000) =>
    fetchApi<TaxReportDto>(`/api/address/${address}/tax-report?year=${year}&maxTransfers=${maxTransfers}`)

  const downloadAddressTaxReportCsv = (address: string, year: number) => {
    const baseUrl = useRuntimeConfig().public.apiBase || ''
    window.open(`${baseUrl}/api/address/${address}/tax-report.csv?year=${year}`, '_blank')
  }

  // Rich list
  const getRichList = (page = 1, limit = 50) =>
    fetchApi<RichListDto>(`/api/stats/rich-list?page=${page}&limit=${limit}`)

  // Supply dashboard
  const getSupplyDashboard = () =>
    fetchApi<SupplyDashboardDto>('/api/stats/supply')

  // Whale alerts
  const getWhaleAlerts = (threshold = 10_000_000_000, limit = 50) =>
    fetchApi<WhaleAlertDto[]>(`/api/stats/whale-alerts?threshold=${threshold}&limit=${limit}`)

  // CSV export helper (opens download in new tab)
  const exportAddressData = (address: string, type = 'transfers', epoch?: number) => {
    const baseUrl = getBaseUrl()
    const epochParam = epoch ? `&epoch=${epoch}` : ''
    window.open(`${baseUrl}/api/address/${address}/export?format=csv&type=${type}${epochParam}`, '_blank')
  }

  // Address batch (for portfolio)
  const getAddressesBatch = (addresses: string[]) =>
    fetchApi<AddressDto[]>('/api/address/batch', {
      method: 'POST',
      body: JSON.stringify({ addresses }),
    })

  // Assets
  const getAssets = () =>
    fetchApi<AssetSummaryDto[]>('/api/assets')

  const getAsset = (name: string, issuer?: string) => {
    const issuerParam = issuer ? `?issuer=${issuer}` : ''
    return fetchApi<AssetDetailDto>(`/api/assets/${name}${issuerParam}`)
  }

  const getAssetHolders = (name: string, page = 1, limit = 50, issuer?: string) => {
    const issuerParam = issuer ? `&issuer=${issuer}` : ''
    return fetchApi<AssetHoldersPageDto>(`/api/assets/${name}/holders?page=${page}&limit=${limit}${issuerParam}`)
  }

  // Transaction graph
  const getAddressGraph = (address: string, hops = 1, limit = 20) =>
    fetchApi<TransactionGraphDto>(`/api/address/${address}/graph?hops=${hops}&limit=${limit}`)

  // Epoch countdown
  const getEpochCountdown = () =>
    fetchApi<EpochCountdownDto>('/api/epoch/countdown')

  // Glassnode-style Analytics
  const getActiveAddressTrends = (period = 'epoch', limit = 50) =>
    fetchApi<ActiveAddressTrendDto[]>(`/api/stats/active-addresses?period=${period}&limit=${limit}`)

  const getNewVsReturningAddresses = (limit = 50) =>
    fetchApi<NewVsReturningDto[]>(`/api/stats/new-vs-returning?limit=${limit}`)

  const getExchangeFlows = (limit = 50) =>
    fetchApi<ExchangeFlowDto>(`/api/stats/exchange-flows?limit=${limit}`)

  const getHolderDistribution = () =>
    fetchApi<HolderDistributionDto>('/api/stats/holder-distribution')

  const getAvgTxSizeTrends = (period = 'epoch', limit = 50) =>
    fetchApi<AvgTxSizeTrendDto[]>(`/api/stats/avg-tx-size?period=${period}&limit=${limit}`)

  // Extended holder distribution with history
  const getHolderDistributionExtended = (historyLimit = 500, from?: string, to?: string) => {
    const params = new URLSearchParams({ historyLimit: String(historyLimit) })
    if (from) params.set('from', from)
    if (to) params.set('to', to)
    return fetchApi<HolderDistributionExtendedDto>(`/api/stats/holder-distribution/extended?${params}`)
  }

  const getHolderDistributionHistory = (limit = 500, from?: string, to?: string) => {
    const params = new URLSearchParams({ limit: String(limit) })
    if (from) params.set('from', from)
    if (to) params.set('to', to)
    return fetchApi<HolderDistributionHistoryDto[]>(`/api/stats/holder-distribution/history?${params}`)
  }

  // Network stats history
  const getNetworkStatsHistory = (limit = 500, from?: string, to?: string) => {
    const params = new URLSearchParams({ limit: String(limit) })
    if (from) params.set('from', from)
    if (to) params.set('to', to)
    return fetchApi<NetworkStatsHistoryDto[]>(`/api/stats/network-stats/history?${params}`)
  }

  const getNetworkStatsExtended = (historyLimit = 500, from?: string, to?: string) => {
    const params = new URLSearchParams({ historyLimit: String(historyLimit) })
    if (from) params.set('from', from)
    if (to) params.set('to', to)
    return fetchApi<NetworkStatsExtendedDto>(`/api/stats/network-stats/extended?${params}`)
  }

  // Burn stats
  const getBurnStatsHistory = (limit = 500, from?: string, to?: string) => {
    const params = new URLSearchParams({ limit: String(limit) })
    if (from) params.set('from', from)
    if (to) params.set('to', to)
    return fetchApi<BurnStatsHistoryDto[]>(`/api/stats/burn-stats/history?${params}`)
  }

  const getBurnStatsExtended = (historyLimit = 500, from?: string, to?: string) => {
    const params = new URLSearchParams({ historyLimit: String(historyLimit) })
    if (from) params.set('from', from)
    if (to) params.set('to', to)
    return fetchApi<BurnStatsExtendedDto>(`/api/stats/burn-stats/extended?${params}`)
  }

  const getBurnStatsByEpoch = (limit = 50) =>
    fetchApi<EpochBurnStatsDto[]>(`/api/stats/burn-stats/by-epoch?limit=${limit}`)

  // Qearn stats
  const getQearnStats = () =>
    fetchApi<QearnStatsDto>('/api/stats/qearn')

  // CCF stats
  const getCcfStats = () =>
    fetchApi<CcfStatsDto>('/api/stats/ccf')

  // Computor revenue
  const getComputorRevenue = (epoch?: number) =>
    fetchApi<ComputorRevenueDto>(epoch ? `/api/stats/computor-revenue/${epoch}` : '/api/stats/computor-revenue')

  // Owner aggregations (computors grouped by operator label from fattydoge)
  const getComputorRevenueByOwner = (epoch?: number) =>
    fetchApi<ComputorRevenueByOwnerDto>(
      epoch ? `/api/stats/computor-revenue/${epoch}/by-owner` : '/api/stats/computor-revenue/by-owner'
    )

  const getOwnerDetail = (epoch: number, owner: string) =>
    fetchApi<OwnerDetailDto>(`/api/stats/owners/${epoch}/${encodeURIComponent(owner)}`)

  // Epochs that have a persisted owner summary — drives the epoch selector
  // on the owners pages so users can't pick epochs with no data.
  const getOwnerEpochs = () =>
    fetchApi<number[]>(`/api/stats/owners/epochs`)

  // Tick votes
  const getTickVotes = (epoch: number, computorIndex?: number) => {
    const params = computorIndex !== undefined ? `?computorIndex=${computorIndex}` : ''
    return fetchApi<TickVotesResponseDto>(`/api/stats/tick-votes/${epoch}${params}`)
  }

  // Execution fee reports
  // Oracle revenue analytics
  const getOracleEpochSummary = (epoch: number) =>
    fetchApi<OracleEpochSummaryDto>(`/api/stats/oracle/${epoch}`)

  const getOracleQueryList = (epoch: number, limit = 50, offset = 0) =>
    fetchApi<OracleQueryListDto>(`/api/stats/oracle/${epoch}/queries?limit=${limit}&offset=${offset}`)

  const getOracleQueryDetail = (epoch: number, queryId: string | number) =>
    fetchApi<OracleQueryDetailDto>(`/api/stats/oracle/${epoch}/query/${queryId}`)

  // Proposals analytics (GQMPROP + CCF)
  const getProposalsEpochs = () =>
    fetchApi<ProposalsEpochsDto>(`/api/stats/proposals/epochs`)

  const getProposalsForEpoch = (epoch: number, contract: 0 | 6 | 8 = 0) =>
    fetchApi<ProposalListDto>(`/api/stats/proposals/${epoch}?contract=${contract}`)

  const getProposalDetail = (epoch: number, contract: 6 | 8, proposalTick: string | number) =>
    fetchApi<ProposalDetailDto>(`/api/stats/proposals/${epoch}/${contract}/${proposalTick}`)

  const getOracleComputorProfile = (
    epoch: number, computorIndex: number, limit = 100, offset = 0
  ) =>
    fetchApi<OracleComputorProfileDto>(
      `/api/stats/oracle/${epoch}/computor/${computorIndex}?limit=${limit}&offset=${offset}`
    )

  const getExecutionFeeSummary = (epoch: number) =>
    fetchApi<ExecutionFeePhaseSummaryDto[]>(`/api/stats/execution-fees/${epoch}`)

  const getExecutionFeeContract = (epoch: number, contractIndex: number) =>
    fetchApi<ExecutionFeeContractResponseDto>(`/api/stats/execution-fees/${epoch}/contract/${contractIndex}`)

  const getExecutionFeePhase = (epoch: number, phaseNumber: number) =>
    fetchApi<ExecutionFeePhaseDetailDto>(`/api/stats/execution-fees/${epoch}/phase/${phaseNumber}`)

  // Miner/Computor Flow
  const getMinerFlowStats = (limit = 500, from?: string, to?: string) => {
    const params = new URLSearchParams({ limit: String(limit) })
    if (from) params.set('from', from)
    if (to) params.set('to', to)
    return fetchApi<MinerFlowSummaryDto>(`/api/miner-flow/stats?${params}`)
  }

  const getComputors = (epoch: number) =>
    fetchApi<ComputorListDto>(`/api/miner-flow/computors/${epoch}`)

  const getFlowVisualization = (emissionEpoch: number, maxDepth = 10) => {
    const params = new URLSearchParams({ maxDepth: String(maxDepth) })
    return fetchApi<FlowVisualizationDto>(`/api/miner-flow/visualization/${emissionEpoch}?${params}`)
  }

  const getFlowHops = (epoch: number, tickStart?: number, tickEnd?: number, maxDepth = 5, limit = 1000) => {
    const params = new URLSearchParams({ maxDepth: String(maxDepth), limit: String(limit) })
    if (tickStart !== undefined) params.set('tickStart', String(tickStart))
    if (tickEnd !== undefined) params.set('tickEnd', String(tickEnd))
    return fetchApi<FlowHopsResponseDto>(`/api/miner-flow/hops/${epoch}?${params}`)
  }

  // Emissions
  const getEmissionSummary = (epoch: number) =>
    fetchApi<EmissionSummaryDto>(`/api/miner-flow/emissions/${epoch}`)

  const getEmissionDetails = (epoch: number) =>
    fetchApi<EmissionDetailsDto>(`/api/miner-flow/emissions/${epoch}/details`)

  const getComputorEmission = (epoch: number, address: string) =>
    fetchApi<ComputorEmissionResponseDto>(`/api/miner-flow/emissions/${epoch}/address/${address}`)

  // Custom flow tracking
  const createCustomFlow = (request: { addresses: string[], startTick: number, balances?: number[], alias?: string, maxHops?: number }) =>
    fetchApi<any>('/api/custom-flow', { method: 'POST', body: JSON.stringify(request) })

  const getCustomFlowJob = (jobId: string) =>
    fetchApi<any>(`/api/custom-flow/${jobId}`)

  const getCustomFlowVisualization = (jobId: string) =>
    fetchApi<any>(`/api/custom-flow/${jobId}/visualization`)

  const getCustomFlowHops = (jobId: string, maxDepth = 10) =>
    fetchApi<any>(`/api/custom-flow/${jobId}/hops?maxDepth=${maxDepth}`)

  const getCustomFlowState = (jobId: string) =>
    fetchApi<any>(`/api/custom-flow/${jobId}/state`)

  return {
    getTicks,
    getTick,
    getTickTransactions,
    getTickLogs,
    getTransactions,
    getTransaction,
    getTransfers,
    getAddress,
    getAddressTransactions,
    getAddressTransfers,
    getAddressActivityRange,
    getAddressLedger,
    search,
    getStats,
    getTxVolumeChart,
    getEpochs,
    getEpoch,
    getEpochTransfersByType,
    getEpochRewards,
    getEpochEmptyTicks,
    getEpochCountdown,
    getEpochMeta,
    getAllEpochMeta,
    getCurrentEpochMeta,
    upsertEpochMeta,
    getAddressRewards,
    getAddressLabel,
    getAddressLabels,
    getAllKnownAddresses,
    getLabelStats,
    getProcedureName,
    getRichList,
    getSupplyDashboard,
    getWhaleAlerts,
    exportAddressData,
    getAddressesBatch,
    getAddressGraph,
    getAssets,
    getAsset,
    getAssetHolders,
    getTopAddresses,
    getSmartContractUsage,
    getAddressFlow,
    getContractReserveHistory,
    getAddressTaxReport,
    downloadAddressTaxReportCsv,
    getActiveAddressTrends,
    getNewVsReturningAddresses,
    getExchangeFlows,
    getHolderDistribution,
    getAvgTxSizeTrends,
    getHolderDistributionExtended,
    getHolderDistributionHistory,
    getNetworkStatsHistory,
    getNetworkStatsExtended,
    getBurnStatsHistory,
    getBurnStatsExtended,
    getBurnStatsByEpoch,
    getQearnStats,
    getCcfStats,
    getComputorRevenue,
    getComputorRevenueByOwner,
    getOwnerDetail,
    getOwnerEpochs,
    getTickVotes,
    getExecutionFeeSummary,
    getExecutionFeeContract,
    getExecutionFeePhase,
    getOracleEpochSummary,
    getOracleQueryList,
    getOracleQueryDetail,
    getOracleComputorProfile,
    getProposalsEpochs,
    getProposalsForEpoch,
    getProposalDetail,
    getMinerFlowStats,
    getComputors,
    getFlowVisualization,
    getFlowHops,
    getEmissionSummary,
    getEmissionDetails,
    getComputorEmission,
    createCustomFlow,
    getCustomFlowJob,
    getCustomFlowVisualization,
    getCustomFlowHops,
    getCustomFlowState,
  }
}

// Types
interface PaginatedResponse<T> {
  items: T[]
  page: number
  limit: number
  totalCount: number
  totalPages: number
  hasNextPage: boolean
  hasPreviousPage: boolean
}

interface TickDto {
  tickNumber: number
  epoch: number
  timestamp: string
  txCount: number
  logCount: number
  isEmpty: boolean
}

interface TickDetailDto extends TickDto {
  transactions: TransactionDto[]
}

interface TransactionDto {
  hash: string
  tickNumber: number
  epoch: number
  fromAddress: string
  toAddress: string
  amount: number
  inputType: number
  inputTypeName?: string
  executed: boolean
  timestamp: string
}

interface TransactionDetailDto extends TransactionDto {
  epoch: number
  inputData?: string
  parsedInput?: ParsedInputData
  logs: LogDto[]
}

// Parsed input data for core/system transactions sent to the burn address
interface ParsedInputData {
  typeName: string
  // VoteCounter / CustomMiningShareCounter
  votes?: number[]
  scores?: number[]
  dataLock?: string
  totalVotes?: number
  totalScore?: number
  nonZeroCount?: number
  // MiningSolution — post-bpp9000 (epoch 224+) carries algorithm + params in nonce[0..2]
  miningSeed?: string
  nonce?: string
  algoType?: number
  algoTypeName?: string
  // Bpp9000-specific (meaningful when algoType === 1)
  bppMode?: number            // nonce[1] bits 4..5 — 1=START, 2=WIRING, 3=LUT
  bppModeName?: string
  bppChangesPerStep?: number  // nonce[1] low nibble — 1..10
  antMutationIndex?: number   // nonce[2] — 0 for standalone bpp9000, else ant-child mutation index
  score?: number
  // FileHeader / FileTrailer
  fileSize?: number
  numberOfFragments?: number
  fileFormat?: string
  lastFileFragmentTransactionDigest?: string
  // FileFragment
  fragmentIndex?: number
  prevFileFragmentTransactionDigest?: string
  payloadSize?: number
  // OracleReplyCommit
  items?: Array<{ queryId: number; replyDigest: string; replyKnowledgeProof: string }>
  // OracleReplyReveal
  queryId?: number
  replyDataHex?: string
  replyDataSize?: number
  parsedReplyFields?: Array<{ name: string; value: string; type: string }>
  // ExecutionFeeReport
  phaseNumber?: number
  numEntries?: number
  entries?: Array<{ contractIndex: number; executionFee: number }>
  // OracleUserQuery
  oracleInterfaceIndex?: number
  oracleInterfaceName?: string
  timeoutMilliseconds?: number
  queryDataHex?: string
  queryDataSize?: number
  parsedQueryFields?: Array<{ name: string; value: string; type: string }>
  // AntColonyMiningSolution (type 12)
  parentTick?: number
  parentSolutionIndexInTick?: number
  anchorTick?: number
  claimedScore?: number
  // OcAuthSignature (type 13) — reuses `items` as list of auth items
  itemCount?: number
  // (items[] is reused for both OracleReplyCommit and OcAuthSignature — the
  // typeName discriminator tells the viewer which shape to expect.)
}

interface SpecialTransactionDto {
  txHash: string
  specialType: string
  specialTypeName: string
  tickNumber: number
  timestamp: string
  logs: LogDto[]
}

interface LogDto {
  tickNumber: number
  logId: number
  logType: number
  logTypeName: string
  txHash?: string
  sourceAddress?: string
  destAddress?: string
  amount: number
  assetName?: string
  timestamp: string
}

interface TransferDto {
  tickNumber: number
  epoch: number
  logId: number
  logType: number
  logTypeName: string
  txHash?: string
  sourceAddress: string
  destAddress: string
  amount: number
  assetName?: string
  timestamp: string
}

interface AddressDto {
  address: string
  balance: number
  incomingAmount: number
  outgoingAmount: number
  txCount: number
  transferCount: number
}

interface SearchResponse {
  query: string
  results: SearchResultDto[]
}

interface SearchResultDto {
  type: number  // 0=Tick, 1=Transaction, 2=Address, 3=Asset
  value: string
  displayName?: string
}

interface NetworkStatsDto {
  latestTick: number
  currentEpoch: number
  totalTransactions: number
  totalTransfers: number
  totalVolume: number
  lastUpdated: string
}

interface ChartDataPointDto {
  date: string
  txCount: number
  volume: number
}

interface EpochSummaryDto {
  epoch: number
  tickCount: number
  emptyTickCount: number
  txCount: number
  totalVolume: number
  activeAddresses: number
  startTime: string
  endTime: string
  firstTick: number
  lastTick: number
}

interface EpochStatsDto {
  epoch: number
  tickCount: number
  emptyTickCount: number
  firstTick: number
  lastTick: number
  startTime: string
  endTime: string
  txCount: number
  totalVolume: number
  uniqueSenders: number
  uniqueReceivers: number
  activeAddresses: number
  transferCount: number
  quTransferred: number
  assetTransferCount: number
  // Qubic puzzle-mining solutions submitted in the epoch
  // (input_type=2 txs directed to the burn address).
  solutionCount: number
}

interface EpochTransferByTypeDto {
  epoch: number
  logType: number
  logTypeName: string
  count: number
  totalAmount: number
}

interface RewardDistributionDto {
  epoch: number
  contractAddress: string
  contractName: string | null
  tickNumber: number
  totalAmount: number
  amountPerShare: number
  transferCount: number
  timestamp: string
}

interface EpochRewardSummaryDto {
  epoch: number
  distributions: RewardDistributionDto[]
  totalRewardsDistributed: number
}

interface ComputorEmptyTickDto {
  computorIndex: number
  address: string
  label: string | null
  emptyTickCount: number
  totalTickCount: number
}

interface EpochEmptyTickStatsDto {
  epoch: number
  totalEmptyTicks: number
  totalTicks: number
  computors: ComputorEmptyTickDto[]
}

interface ContractRewardHistoryDto {
  contractAddress: string
  contractName: string | null
  distributions: RewardDistributionDto[]
  totalAllTimeDistributed: number
  page: number
  limit: number
  totalCount: number
  totalPages: number
  hasNextPage: boolean
  hasPreviousPage: boolean
}

interface AddressLabelDto {
  address: string
  label: string | null
  type: 'unknown' | 'known' | 'exchange' | 'smartcontract' | 'tokenissuer' | 'burn'
  contractIndex?: number | null
  website?: string | null
}

interface KnownAddressDto {
  address: string
  label: string
  type: string
  contractIndex?: number | null
  website?: string | null
}

interface LabelStatsDto {
  totalLabels: number
  byType: Record<string, number>
}

interface ProcedureLookupDto {
  contractAddress: string
  inputType: number
  procedureName: string | null
}

// Analytics DTOs
interface TopAddressDto {
  address: string
  label: string | null
  type: string | null
  sentVolume: number
  receivedVolume: number
  totalVolume: number
  sentCount: number
  receivedCount: number
  totalCount: number
}

interface FlowNodeDto {
  address: string
  label: string | null
  type: string | null
  totalAmount: number
  transactionCount: number
}

interface AddressFlowDto {
  address: string
  label: string | null
  type: string | null
  inbound: FlowNodeDto[]
  outbound: FlowNodeDto[]
}

interface SmartContractUsageDto {
  address: string
  name: string
  contractIndex: number | null
  callCount: number
  totalAmount: number
  uniqueCallers: number
}

// Glassnode-style Analytics Types
interface ActiveAddressTrendDto {
  epoch: number | null
  date: string | null
  uniqueSenders: number
  uniqueReceivers: number
  totalActive: number
}

interface NewVsReturningDto {
  epoch: number
  newAddresses: number
  returningAddresses: number
  totalAddresses: number
}

interface ExchangeFlowDataPointDto {
  epoch: number
  inflowVolume: number
  inflowCount: number
  outflowVolume: number
  outflowCount: number
  netFlow: number
}

interface ExchangeFlowDto {
  dataPoints: ExchangeFlowDataPointDto[]
  totalInflow: number
  totalOutflow: number
}

interface HolderBracketDto {
  name: string
  count: number
  balance: number
  percentageOfSupply: number
}

interface HolderDistributionDto {
  brackets: HolderBracketDto[]
  totalHolders: number
  totalBalance: number
}

interface AvgTxSizeTrendDto {
  epoch: number | null
  date: string | null
  txCount: number
  totalVolume: number
  avgTxSize: number
  medianTxSize: number
}

// Concentration metrics for holder distribution
interface ConcentrationMetricsDto {
  top10Balance: number
  top10Percent: number
  top50Balance: number
  top50Percent: number
  top100Balance: number
  top100Percent: number
}

// Historical snapshot of holder distribution
interface HolderDistributionHistoryDto {
  epoch: number
  snapshotAt: string
  tickStart: number
  tickEnd: number
  brackets: HolderBracketDto[]
  totalHolders: number
  totalBalance: number
  concentration: ConcentrationMetricsDto
  dataSource: string
}

// Extended holder distribution with history
interface HolderDistributionExtendedDto {
  current: HolderDistributionDto
  history: HolderDistributionHistoryDto[]
}

// Network stats history snapshot (for a specific tick window)
interface NetworkStatsHistoryDto {
  epoch: number
  snapshotAt: string
  tickStart: number
  tickEnd: number
  totalTransactions: number
  totalTransfers: number
  totalVolume: number
  uniqueSenders: number
  uniqueReceivers: number
  totalActiveAddresses: number
  newAddresses: number
  returningAddresses: number
  exchangeInflowVolume: number
  exchangeInflowCount: number
  exchangeOutflowVolume: number
  exchangeOutflowCount: number
  exchangeNetFlow: number
  scCallCount: number
  scUniqueCallers: number
  avgTxSize: number
  medianTxSize: number
  newUsers100MPlus: number
  newUsers1BPlus: number
  newUsers10BPlus: number
}

// Extended network stats with history
interface NetworkStatsExtendedDto {
  current: NetworkStatsHistoryDto | null
  history: NetworkStatsHistoryDto[]
}

// Burn stats history snapshot
interface BurnStatsHistoryDto {
  epoch: number
  snapshotAt: string
  tickStart: number
  tickEnd: number
  totalBurned: number
  burnCount: number
  burnAmount: number
  dustBurnCount: number
  dustBurned: number
  transferBurnCount: number
  transferBurned: number
  uniqueBurners: number
  largestBurn: number
  cumulativeBurned: number
}

// Extended burn stats with history
interface BurnStatsExtendedDto {
  current: BurnStatsHistoryDto | null
  history: BurnStatsHistoryDto[]
  allTimeTotalBurned: number
}

interface EpochBurnStatsDto {
  epoch: number
  circulatingSupply: number
  totalEmitted: number
  totalBurned: number
}

// Qearn stats
interface QearnEpochStatsDto {
  epoch: number
  totalBurned: number
  burnCount: number
  totalInput: number
  inputCount: number
  totalOutput: number
  outputCount: number
  uniqueLockers: number
  uniqueUnlockers: number
}

interface QearnStatsDto {
  epochs: QearnEpochStatsDto[]
  allTimeTotalBurned: number
  allTimeTotalInput: number
  allTimeTotalOutput: number
}

// CCF stats
interface CcfTransferDto {
  destination: string
  url: string
  amount: number
  tick: number
  epoch: number
  success: boolean
}

interface CcfRegularPaymentDto {
  destination: string
  url: string
  amount: number
  tick: number
  epoch: number
  periodIndex: number
  success: boolean
}

interface CcfProposalDto {
  proposalIndex: number
  proposerAddress: string
  url: string
  proposalType: number
  proposalTick: number
  epoch: number
  transferDestination: string | null
  transferAmount: number | null
  totalVotesAuthorized: number
  totalVotesCast: number
  noVotes: number
  yesVotes: number
  passed: boolean
  isActive: boolean
}

interface CcfSubscriptionDto {
  destination: string
  url: string
  amountPerPeriod: number
  numberOfPeriods: number
  currentPeriod: number
  weeksPerPeriod: number
  startEpoch: number
}

interface CcfEpochSpendingDto {
  epoch: number
  totalSpent: number
  transferCount: number
}

interface CcfStatsDto {
  activeProposals: CcfProposalDto[]
  pastProposals: CcfProposalDto[]
  transfers: CcfTransferDto[]
  regularPayments: CcfRegularPaymentDto[]
  activeSubscriptions: CcfSubscriptionDto[]
  totalSpent: number
  totalTransferCount: number
  proposalFee: number
  spendingByEpoch: CcfEpochSpendingDto[]
}

// Computor revenue
interface ComputorRevenueEntryDto {
  computorIndex: number
  address: string
  label: string | null
  txScore: number             // V1: per-computor TX points sum (legacy)
  voteScore: number           // metric only under V2
  miningScore: number         // DOGE shares
  slidingWindowTxScore: number // V2: sliding-window TX score (canonical)
  oracleScore: number          // V2: oracle revenue points (= estimatedPoints)
  txFactor: number
  voteFactor: number
  oracleFactor: number         // V2: 0..1024
  miningFactor: number
  combinedMandatoryFactor: number // V2: M = (17·tx + 3·oracle)/20
  revenueV1: number
  revenueV2: number
  revenueFormula: number       // 1 (V1), 2 (V2), or 3 (multi-dim)
  revenue: number              // active revenue (multi-dim ≥218, else V2 ≥209, else V1)
  // Multi-dimension (qubic v1.296.0). 0 for pre-218 / pre-multi-dim records.
  multiDimTxScore: number        // asymmetric-L2 TX score
  multiDimTxFactor: number       // 0..1024
  multiDimDogeRootScaled: number // 0..1024 = √(dogeFactor·S)
  revenueMultiDim: number        // multi-dim revenue
}

interface ComputorRevenueDto {
  epoch: number
  computorCount: number
  issuanceRate: number
  txQuorumScore: number
  voteQuorumScore: number
  oracleQuorumScore: number
  miningQuorumScore: number
  activeFormula: number   // 1 (V1), 2 (V2), or 3 (multi-dim) — which formula is in use for this epoch
  totalComputorRevenue: number
  arbRevenue: number
  computors: ComputorRevenueEntryDto[]
  dataTick: number        // highest indexed tick this snapshot was computed against
  computedAt: string      // ISO timestamp when the snapshot was computed
  miningDisabled: boolean // true when DOGE/custom-mining has stopped contributing (mirrors core REVENUE_DOGE_DISABLED)
}

// Owner aggregations
export interface ComputorOwnerEntryDto {
  owner: string
  computorCount: number
  totalRevenue: number
  avgRevenue: number
  maxRevenue: number
  minRevenue: number
  avgMiningFactor: number          // 0..1024
  avgDogeRootScaled: number        // 0..1024
  computorsWithDogeMining: number  // count with miningFactor > 0
  dogePoints: number               // DOGE merged-mining shares
  dogeParticipationPercent: number // share of total network DOGE points (0..100)
  qubicSolutions: number           // input_type=2 txs to this owner's computors
  qubicSolutionsPercent: number    // share of total network qubic solutions
  computorIndices: number[]
}

export interface ComputorRevenueByOwnerDto {
  epoch: number
  ownerCount: number
  computorsWithOwner: number
  computorsWithoutOwner: number
  totalAttributedRevenue: number
  totalDogePoints: number
  totalQubicSolutions: number
  owners: ComputorOwnerEntryDto[]
}

export interface OwnerComputorDto {
  computorIndex: number
  address: string
  revenue: number
  miningFactor: number
  multiDimDogeRootScaled: number
  dogePoints: number
  qubicSolutions: number
}

export interface OwnerDetailDto {
  epoch: number
  owner: string
  computorCount: number
  totalRevenue: number
  avgRevenue: number
  computors: OwnerComputorDto[]
}

// Tick votes
interface TickVoteWindowDto {
  tick: number
  minVotes: number
  maxVotes: number
  avgVotes: number
  medianVotes: number
  quorumThreshold: number
}

interface TickVoteComputorWindowDto {
  tick: number
  accumulatedVotes: number
}

interface TickVotesResponseDto {
  epoch: number
  computorIndex: number | null
  summary: TickVoteWindowDto[] | null
  computorVotes: TickVoteComputorWindowDto[] | null
}

// Execution fee reports
interface ExecutionFeePhaseSummaryDto {
  phaseNumber: number
  phaseTick: number
  phaseTimestamp: string | null
  contractIndex: number
  minFee: number
  maxFee: number
  avgFee: number
  medianFee: number
  agreedFee: number
  reportCount: number
  reports?: ExecutionFeeContractEntryDto[] | null
}

interface ExecutionFeeContractEntryDto {
  computorIndex: number
  reportedFee: number
  txHash?: string | null
}

interface ExecutionFeeContractPhaseDto {
  phaseNumber: number
  phaseTick: number
  phaseTimestamp: string | null
  agreedFee: number
  reports: ExecutionFeeContractEntryDto[]
}

interface ExecutionFeeContractResponseDto {
  epoch: number
  contractIndex: number
  phases: ExecutionFeeContractPhaseDto[]
}

interface ExecutionFeePhaseDetailDto {
  epoch: number
  phaseNumber: number
  phaseTick: number
  contracts: ExecutionFeePhaseSummaryDto[]
  txCountsByInputType?: PhaseInputTypeCountDto[] | null
}

// ── Oracle revenue analytics ──────────────────────────────────────────

interface OracleComputorEntryDto {
  computorIndex: number
  commits: number
  reveals: number
  estimatedPoints: number
  // V2 oracle revenue factor (0..1024). Mirrors qubic core ComputeRevFactor.
  oracleFactor: number
  avgTickOffset: number
  participations: number
}

interface OracleEpochSummaryDto {
  epoch: number
  totalQueries: number
  totalCommits: number
  totalReveals: number
  dataFromAggregates: boolean
  computors: OracleComputorEntryDto[]
}

interface OracleQueryListEntryDto {
  queryId: string         // ulong serializes as string in JSON.NET sometimes; treat as string-or-number
  firstCommitTick: number
  lastCommitTick: number
  quorumCutoffTick: number
  totalCommits: number
  totalReveals: number
  commitsInQuorum: number
  uniqueCommittors: number
}

interface OracleQueryListDto {
  epoch: number
  totalCount: number
  dataFromAggregates: boolean
  items: OracleQueryListEntryDto[]
}

interface OracleQueryComputorEntryDto {
  computorIndex: number
  commitTick: number | null
  revealTick: number | null
  rank: number | null
  isInQuorum: boolean
  ticksAfterFirst: number | null
  commitTxHash: string | null
}

interface OracleQueryTickHistogramDto {
  tick: number
  commitCount: number
  cumulativeCount: number
}

interface OracleQueryOriginatingTxDto {
  hash: string
  tickNumber: number
  fromAddress: string
  toAddress: string
  amount: number
  inputData: string
  timestamp: string
  executed: boolean
}

interface OracleQueryReplyDigestEntryDto {
  digest: string
  count: number
}

interface OracleQueryRevealedAnswerDto {
  answerHex: string
  lengthBytes: number
  computorCount: number
}

interface OracleQueryDetailDto {
  epoch: number
  queryId: string
  firstCommitTick: number
  lastCommitTick: number
  quorumCutoffTick: number
  totalCommits: number
  totalReveals: number
  commitsInQuorum: number
  rawEventsAvailable: boolean
  tickHistogram: OracleQueryTickHistogramDto[]
  computors: OracleQueryComputorEntryDto[]
  originatingTxCandidates: OracleQueryOriginatingTxDto[]
  commitDigestDistribution: OracleQueryReplyDigestEntryDto[] | null
  revealDigestDistribution: OracleQueryReplyDigestEntryDto[] | null
  revealedAnswers: OracleQueryRevealedAnswerDto[] | null
}

interface OracleComputorQueryEntryDto {
  queryId: string
  commitTick: number
  commitTimestamp: string
  rank: number
  isInQuorum: boolean
  ticksAfterFirst: number
}

interface OracleComputorProfileDto {
  epoch: number
  computorIndex: number
  commits: number
  reveals: number
  estimatedPoints: number
  oracleFactor: number   // 0..1024 — see OracleComputorEntryDto
  quorumScore: number    // rank-451 estimated_points across the epoch
  avgTickOffset: number
  participations: number
  rawEventsAvailable: boolean
  totalQueries: number
  queries: OracleComputorQueryEntryDto[]
}

interface PhaseInputTypeCountDto {
  inputType: number
  totalCount: number
  executedCount: number
  toAddress: string
}

// Rich list
interface RichListEntryDto {
  rank: number
  address: string
  label: string | null
  type: string | null
  balance: number
  balanceFormatted: string
  percentageOfSupply: number
}

interface RichListDto {
  entries: RichListEntryDto[]
  page: number
  limit: number
  totalCount: number
  totalPages: number
  totalBalance: number
  snapshotEpoch: number
}

// Supply dashboard
interface EmissionDonationDto {
  address: string
  label: string | null
  amount: number
}

interface EmissionDataPointDto {
  epoch: number
  computorEmission: number
  arbRevenue: number
  donations: EmissionDonationDto[]
  donationTotal: number
  computorCount: number
}

interface BurnDataPointDto {
  epoch: number
  snapshotAt: string
  burnAmount: number
  burnCount: number
}

interface SupplyDashboardDto {
  circulatingSupply: number
  totalEmitted: number
  totalBurned: number
  latestEpochEmission: number
  epochCount: number
  snapshotEpoch: number
  supplyCap: number
  supplyCapProgress: number
  emissionHistory: EmissionDataPointDto[]
  burnHistory: BurnDataPointDto[]
}

// Whale alerts
interface WhaleAlertDto {
  tickNumber: number
  epoch: number
  txHash: string
  sourceAddress: string
  sourceLabel: string | null
  sourceType: string | null
  destAddress: string
  destLabel: string | null
  destType: string | null
  amount: number
  amountFormatted: string
  timestamp: string
}

// Assets
interface AssetSummaryDto {
  assetName: string
  issuerAddress: string
  issuerLabel: string | null
  numberOfDecimalPlaces: number
  totalSupply: number
  holderCount: number
}

interface AssetHolderDetailDto {
  address: string
  label: string | null
  type: string | null
  ownedShares: number
  possessedShares: number
}

interface AssetDetailDto {
  assetName: string
  issuerAddress: string
  issuerLabel: string | null
  numberOfDecimalPlaces: number
  totalSupply: number
  holderCount: number
  snapshotEpoch: number
  topHolders: AssetHolderDetailDto[]
}

interface AssetHoldersPageDto {
  holders: AssetHolderDetailDto[]
  page: number
  limit: number
  totalCount: number
  totalPages: number
}

// Transaction graph
interface GraphNodeDto {
  address: string
  label: string | null
  type: string | null
  totalVolume: number
  depth: number
}

interface GraphLinkDto {
  source: string
  target: string
  amount: number
  txCount: number
}

interface TransactionGraphDto {
  nodes: GraphNodeDto[]
  links: GraphLinkDto[]
}

// Address activity range (first/last seen)
interface AddressActivityRangeDto {
  firstTick: number | null
  firstTimestamp: string | null
  firstEpoch: number | null
  lastTick: number | null
  lastTimestamp: string | null
  lastEpoch: number | null
}

interface AddressLedgerDto {
  address: string
  epoch: number
  openingBalance: number
  closingBalance: number
  entries: LedgerEntryDto[]
}

interface LedgerEntryDto {
  tickNumber: number
  timestamp: string
  txHash: string | null
  logType: number
  logTypeName: string
  counterpartyAddress: string | null
  direction: 'in' | 'out'
  amount: number
  runningBalance: number
}

// Epoch countdown
interface EpochCountdownDto {
  currentEpoch: number
  currentEpochStart: string
  averageEpochDurationMs: number
  estimatedEpochEnd: string
  currentTick: number
}

// Epoch metadata
interface EpochMetaDto {
  epoch: number
  initialTick: number
  endTick: number
  endTickStartLogId: number
  endTickEndLogId: number
  isComplete: boolean
  updatedAt: string
}

// Miner/Computor Flow Types
interface ComputorDto {
  epoch: number
  address: string
  index: number
  label: string | null
}

interface ComputorListDto {
  epoch: number
  computors: ComputorDto[]
  count: number
  importedAt: string | null
}

interface MinerFlowStatsDto {
  epoch: number
  snapshotAt: string
  tickStart: number
  tickEnd: number
  emissionEpoch: number
  totalEmission: number
  computorCount: number
  totalOutflow: number
  outflowTxCount: number
  flowToExchangeDirect: number
  flowToExchange1Hop: number
  flowToExchange2Hop: number
  flowToExchange3Plus: number
  flowToExchangeTotal: number
  flowToExchangeCount: number
  flowToOther: number
  minerNetPosition: number
  hop1Volume: number
  hop2Volume: number
  hop3Volume: number
  hop4PlusVolume: number
}

interface MinerFlowSummaryDto {
  latest: MinerFlowStatsDto | null
  history: MinerFlowStatsDto[]
  totalEmissionTracked: number
  totalFlowToExchange: number
  averageExchangeFlowPercent: number
}

interface FlowVisualizationNodeDto {
  id: string
  address: string
  label: string | null
  type: string
  totalInflow: number
  totalOutflow: number
  depth: number
}

interface FlowVisualizationLinkDto {
  sourceId: string
  targetId: string
  amount: number
  transactionCount: number
}

interface FlowVisualizationDto {
  epoch: number
  tickStart: number
  tickEnd: number
  nodes: FlowVisualizationNodeDto[]
  links: FlowVisualizationLinkDto[]
  maxDepth: number
  totalTrackedVolume: number
}

interface FlowHopDto {
  epoch: number
  tickNumber: number
  timestamp: string
  txHash: string
  sourceAddress: string
  sourceLabel: string | null
  sourceType: string | null
  destAddress: string
  destLabel: string | null
  destType: string | null
  amount: number
  originAddress: string
  originType: string
  hopLevel: number
}

interface FlowHopsResponseDto {
  epoch: number
  tickStart: number
  tickEnd: number
  maxDepth: number
  totalHops: number
  hops: FlowHopDto[]
}

// Emission Types
interface ComputorEmissionDto {
  epoch: number
  computorIndex: number
  address: string
  label: string | null
  emissionAmount: number
  emissionTick: number
  emissionTimestamp: string
}

interface EmissionSummaryDto {
  epoch: number
  computorCount: number
  totalEmission: number
  emissionTick: number
  importedAt: string
}

interface EmissionDetailsDto {
  epoch: number
  computorCount: number
  totalEmission: number
  emissionTick: number
  importedAt: string
  emissions: ComputorEmissionDto[]
}

interface ComputorEmissionResponseDto {
  epoch: number
  address: string
  emission: number
}

interface ContractReserveSampleDto {
  timestamp: string
  balance: number
}

interface ContractReserveHistoryDto {
  address: string
  contractIndex: number | null
  label: string | null
  daysRequested: number
  sampleCount: number
  currentBalance: number
  // QU per day; positive = reserve falling, negative = growing.
  burnRatePerDay: number
  estimatedRunwayDays: number | null
  samples: ContractReserveSampleDto[]
}

interface TaxReportTransferDto {
  timestamp: string
  tickNumber: number
  epoch: number
  txHash: string | null
  direction: 'in' | 'out'
  counterparty: string
  counterpartyLabel: string | null
  amount: number
  runningBalance: number
  logType: number
  logTypeName: string
}

interface TaxReportMonthDto {
  month: number
  monthName: string
  openingBalance: number
  closingBalance: number
  totalIn: number
  totalOut: number
  inboundCount: number
  outboundCount: number
  netCount: number
  netChange: number
}

interface TaxReportDto {
  address: string
  addressLabel: string | null
  year: number
  periodStart: string
  periodEnd: string
  openingBalance: number
  closingBalance: number
  totalIn: number
  totalOut: number
  inboundCount: number
  outboundCount: number
  totalCount: number
  netChange: number
  truncated: boolean
  maxTransfers: number
  months: TaxReportMonthDto[]
  transfers: TaxReportTransferDto[]
}

export type {
  PaginatedResponse,
  TickDto,
  TickDetailDto,
  TransactionDto,
  TransactionDetailDto,
  SpecialTransactionDto,
  LogDto,
  TransferDto,
  AddressDto,
  SearchResponse,
  SearchResultDto,
  NetworkStatsDto,
  ChartDataPointDto,
  EpochSummaryDto,
  EpochStatsDto,
  EpochTransferByTypeDto,
  RewardDistributionDto,
  EpochRewardSummaryDto,
  EpochEmptyTickStatsDto,
  ComputorEmptyTickDto,
  ContractRewardHistoryDto,
  AddressLabelDto,
  KnownAddressDto,
  LabelStatsDto,
  ProcedureLookupDto,
  TopAddressDto,
  FlowNodeDto,
  AddressFlowDto,
  SmartContractUsageDto,
  ActiveAddressTrendDto,
  NewVsReturningDto,
  ExchangeFlowDataPointDto,
  ExchangeFlowDto,
  HolderBracketDto,
  HolderDistributionDto,
  AvgTxSizeTrendDto,
  ConcentrationMetricsDto,
  HolderDistributionHistoryDto,
  HolderDistributionExtendedDto,
  NetworkStatsHistoryDto,
  NetworkStatsExtendedDto,
  RichListEntryDto,
  RichListDto,
  SupplyDashboardDto,
  AddressActivityRangeDto,
  EpochCountdownDto,
  EpochMetaDto,
  ComputorDto,
  ComputorListDto,
  MinerFlowStatsDto,
  MinerFlowSummaryDto,
  FlowVisualizationNodeDto,
  FlowVisualizationLinkDto,
  FlowVisualizationDto,
  FlowHopDto,
  FlowHopsResponseDto,
  ComputorEmissionDto,
  EmissionSummaryDto,
  EmissionDetailsDto,
  ComputorEmissionResponseDto,
  ParsedInputData,
  WhaleAlertDto,
  AssetSummaryDto,
  AssetDetailDto,
  AssetHolderDetailDto,
  AssetHoldersPageDto,
  GraphNodeDto,
  GraphLinkDto,
  TransactionGraphDto,
  CcfStatsDto,
  CcfTransferDto,
  CcfRegularPaymentDto,
  CcfProposalDto,
  CcfSubscriptionDto,
  CcfEpochSpendingDto,
  ContractReserveSampleDto,
  ContractReserveHistoryDto,
  TaxReportTransferDto,
  TaxReportMonthDto,
  TaxReportDto,
  ProposalsEpochsDto,
  ProposalListDto,
  ProposalSummaryDto,
  ProposalResultDto,
  ProposalDetailDto,
  ProposalVoteDto,
  ProposalVoteTimeBucketDto,
  ProposalOwnerMatrixDto,
  ProposalOwnerMatrixCellDto,
}

// ── Proposals (GQMPROP + CCF) ─────────────────────────────────────────
interface ProposalsEpochsDto { epochs: number[] }

interface ProposalResultDto {
  totalAuthorized: number
  totalCasted: number
  optionCounts: number[]
  yesCount: number
  noCount: number
  winningOption: number | null
  thresholdMet: boolean
  isCommitted: boolean
  transferVerified: boolean
  transferVerificationTx: string | null
  isLiveTally: boolean
}

interface ProposalSummaryDto {
  epoch: number
  contractIndex: number
  contractName: string
  proposalTick: string    // stringified ulong
  proposalIndex: number
  proposalType: number
  proposalClass: number
  proposalClassName: string
  optionCount: number
  proposerIdentity: string
  proposerOwner: string | null
  url: string
  proposalTime: string
  txHash: string
  isCancelled: boolean
  revisionCount: number
  firstProposalTick: string
  firstProposalTime: string
  transferDestination: string | null
  transferDestinationLabel: string | null
  transferAmounts: number[]
  transferInEpochTargetEpoch: number
  variableId: string
  variableValues: number[]
  variableScalarMin: number
  variableScalarMax: number
  variableScalarProposed: number
  isSubscription: boolean
  subscriptionWeeksPerPeriod: number
  subscriptionAmountPerPeriod: string
  subscriptionNumberOfPeriods: number
  subscriptionStartEpoch: number
  result: ProposalResultDto | null
}

interface ProposalListDto {
  epoch: number
  totalCount: number
  items: ProposalSummaryDto[]
}

interface ProposalVoteDto {
  voterIdentity: string
  computorIndex: number | null
  owner: string | null
  tickNumber: string
  timestamp: string
  voteValue: number
  isWithdraw: boolean
  option: number
  txHash: string
}

interface ProposalVoteTimeBucketDto {
  bucketStart: string
  totalVotes: number
  optionCounts: number[]
}

interface ProposalOwnerMatrixCellDto {
  owner: string
  computorCount: number
  optionCounts: number[]
  notVoted: number
  withdrawn: number
}

interface ProposalOwnerMatrixDto {
  rows: ProposalOwnerMatrixCellDto[]
  optionCount: number
}

interface ProposalDetailDto {
  summary: ProposalSummaryDto
  votes: ProposalVoteDto[]
  timeline: ProposalVoteTimeBucketDto[]
  ownerMatrix: ProposalOwnerMatrixDto
}
