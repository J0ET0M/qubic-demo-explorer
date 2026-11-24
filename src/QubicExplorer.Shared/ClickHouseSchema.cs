namespace QubicExplorer.Shared;

/// <summary>
/// Contains the ClickHouse schema DDL statements for the qubic database.
/// Each statement is a separate string to be executed individually.
/// </summary>
public static class ClickHouseSchema
{
    public const string DatabaseName = "qubic";

    public static string CreateDatabase => $"CREATE DATABASE IF NOT EXISTS {DatabaseName}";

    /// <summary>
    /// Returns all DDL statements needed to initialize the schema.
    /// Must be executed in order after creating the database.
    /// </summary>
    public static IReadOnlyList<string> GetSchemaStatements() =>
    [
        // Ticks table
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.ticks (
            tick_number UInt64 CODEC(DoubleDelta, LZ4),
            epoch UInt32 CODEC(DoubleDelta, LZ4),
            timestamp DateTime64(3) CODEC(Delta, LZ4),
            tx_count UInt32 CODEC(LZ4),
            tx_count_filtered UInt32 CODEC(LZ4),
            log_count UInt32 CODEC(LZ4),
            log_count_filtered UInt32 CODEC(LZ4),
            created_at DateTime64(3) DEFAULT now64(3),
            is_empty UInt8 DEFAULT 0 CODEC(LZ4)
        ) ENGINE = ReplacingMergeTree(created_at)
        PARTITION BY epoch
        ORDER BY tick_number
        """,

        // Transactions table
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.transactions (
            hash String CODEC(LZ4HC),
            tick_number UInt64 CODEC(DoubleDelta, LZ4),
            epoch UInt32 CODEC(DoubleDelta, LZ4),
            from_address String CODEC(LZ4HC),
            to_address String CODEC(LZ4HC),
            amount UInt64 CODEC(T64, LZ4),
            input_type UInt16 CODEC(LZ4),
            input_data String CODEC(LZ4HC),
            executed UInt8 CODEC(LZ4),
            log_id_from Int32 CODEC(LZ4),
            log_id_length UInt16 CODEC(LZ4),
            timestamp DateTime64(3) CODEC(Delta, LZ4),
            created_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(created_at)
        PARTITION BY epoch
        ORDER BY (tick_number, hash)
        """,

        // Transaction indexes.
        //
        // idx_hash uses a tight bloom (0.1% FPR) and per-granule resolution so
        // single-hash lookups (the tx detail page) hit ≪1 GiB of read I/O
        // instead of multiple GiB. Existing deployments need a one-shot
        // DROP INDEX + ADD INDEX + MATERIALIZE INDEX migration; the IF NOT
        // EXISTS guard below keeps fresh installs idempotent.
        //
        // idx_input_type uses a set index (exhaustive — zero false positives)
        // since input_type has < 20 distinct values; this fixes the V1 revenue
        // path's "scan-the-whole-epoch for input_type = 1" query.
        $"ALTER TABLE {DatabaseName}.transactions ADD INDEX IF NOT EXISTS idx_from from_address TYPE bloom_filter(0.001) GRANULARITY 1",
        $"ALTER TABLE {DatabaseName}.transactions ADD INDEX IF NOT EXISTS idx_to to_address TYPE bloom_filter(0.001) GRANULARITY 1",
        $"ALTER TABLE {DatabaseName}.transactions ADD INDEX IF NOT EXISTS idx_hash hash TYPE bloom_filter(0.001) GRANULARITY 1",
        $"ALTER TABLE {DatabaseName}.transactions ADD INDEX IF NOT EXISTS idx_input_type input_type TYPE set(0) GRANULARITY 4",

        // Projections: alternate sort order for fast address lookups (avoids scanning 30M+ rows)
        $"ALTER TABLE {DatabaseName}.transactions ADD PROJECTION IF NOT EXISTS proj_from_address (SELECT * ORDER BY from_address, tick_number)",
        $"ALTER TABLE {DatabaseName}.transactions ADD PROJECTION IF NOT EXISTS proj_to_address (SELECT * ORDER BY to_address, tick_number)",

        // Logs table
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.logs (
            tick_number UInt64 CODEC(DoubleDelta, LZ4),
            epoch UInt32 CODEC(DoubleDelta, LZ4),
            log_id UInt32 CODEC(DoubleDelta, LZ4),
            log_type UInt8 CODEC(LZ4),
            tx_hash String CODEC(LZ4HC),
            input_type UInt16 CODEC(LZ4),
            source_address String CODEC(LZ4HC),
            dest_address String CODEC(LZ4HC),
            amount UInt64 CODEC(T64, LZ4),
            asset_name String CODEC(LZ4HC),
            raw_data String CODEC(LZ4HC),
            timestamp DateTime64(3) CODEC(Delta, LZ4),
            created_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(created_at)
        PARTITION BY epoch
        ORDER BY (tick_number, log_id)
        """,

        // Migration: add input_type column to existing logs table
        $"ALTER TABLE {DatabaseName}.logs ADD COLUMN IF NOT EXISTS input_type UInt16 DEFAULT 0 AFTER tx_hash",

        // Log indexes
        $"ALTER TABLE {DatabaseName}.logs ADD INDEX IF NOT EXISTS idx_source source_address TYPE bloom_filter GRANULARITY 4",
        $"ALTER TABLE {DatabaseName}.logs ADD INDEX IF NOT EXISTS idx_dest dest_address TYPE bloom_filter GRANULARITY 4",
        $"ALTER TABLE {DatabaseName}.logs ADD INDEX IF NOT EXISTS idx_type log_type TYPE set(20) GRANULARITY 4",
        $"ALTER TABLE {DatabaseName}.logs ADD INDEX IF NOT EXISTS idx_tx_hash tx_hash TYPE bloom_filter GRANULARITY 4",

        // Projections: alternate sort order for fast address lookups on logs
        $"ALTER TABLE {DatabaseName}.logs ADD PROJECTION IF NOT EXISTS proj_source_address (SELECT * ORDER BY source_address, tick_number)",
        $"ALTER TABLE {DatabaseName}.logs ADD PROJECTION IF NOT EXISTS proj_dest_address (SELECT * ORDER BY dest_address, tick_number)",

        // Assets table
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.assets (
            asset_name String,
            issuer_address String,
            tick_number UInt64,
            total_supply UInt64,
            created_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(created_at)
        ORDER BY asset_name
        """,

        // Indexer state
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.indexer_state (
            key String,
            value String,
            updated_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(updated_at)
        ORDER BY key
        """,

        // Daily transaction volume
        $"""
        CREATE MATERIALIZED VIEW IF NOT EXISTS {DatabaseName}.daily_tx_volume
        ENGINE = SummingMergeTree()
        ORDER BY date
        AS SELECT
            toDate(timestamp) as date,
            count() as tx_count,
            sum(amount) as total_volume
        FROM {DatabaseName}.transactions
        GROUP BY date
        """,

        // Daily log stats
        $"""
        CREATE MATERIALIZED VIEW IF NOT EXISTS {DatabaseName}.daily_log_stats
        ENGINE = SummingMergeTree()
        ORDER BY (date, log_type)
        AS SELECT
            toDate(timestamp) as date,
            log_type,
            count() as log_count
        FROM {DatabaseName}.logs
        GROUP BY date, log_type
        """,

        // Hourly activity
        $"""
        CREATE MATERIALIZED VIEW IF NOT EXISTS {DatabaseName}.hourly_activity
        ENGINE = SummingMergeTree()
        ORDER BY hour
        AS SELECT
            toStartOfHour(timestamp) as hour,
            count() as tx_count,
            sum(amount) as total_volume,
            uniq(from_address) as unique_senders,
            uniq(to_address) as unique_receivers
        FROM {DatabaseName}.transactions
        GROUP BY hour
        """,

        // Epoch transaction stats
        $"""
        CREATE MATERIALIZED VIEW IF NOT EXISTS {DatabaseName}.epoch_tx_stats
        ENGINE = SummingMergeTree()
        ORDER BY epoch
        AS SELECT
            epoch,
            count() as tx_count,
            sum(amount) as total_volume,
            uniqState(from_address) as unique_senders_state,
            uniqState(to_address) as unique_receivers_state
        FROM {DatabaseName}.transactions
        GROUP BY epoch
        """,

        // Epoch transfer stats
        $"""
        CREATE MATERIALIZED VIEW IF NOT EXISTS {DatabaseName}.epoch_transfer_stats
        ENGINE = SummingMergeTree()
        ORDER BY epoch
        AS SELECT
            epoch,
            count() as transfer_count,
            sum(amount) as qu_transferred
        FROM {DatabaseName}.logs
        WHERE log_type = 0
        GROUP BY epoch
        """,

        // Epoch transfer by type
        $"""
        CREATE MATERIALIZED VIEW IF NOT EXISTS {DatabaseName}.epoch_transfer_by_type
        ENGINE = SummingMergeTree()
        ORDER BY (epoch, log_type)
        AS SELECT
            epoch,
            log_type,
            count() as count,
            sum(amount) as total_amount
        FROM {DatabaseName}.logs
        GROUP BY epoch, log_type
        """,

        // Epoch tick stats
        $"""
        CREATE MATERIALIZED VIEW IF NOT EXISTS {DatabaseName}.epoch_tick_stats
        ENGINE = AggregatingMergeTree()
        ORDER BY epoch
        AS SELECT
            epoch,
            countState() as tick_count_state,
            sumState(is_empty) as empty_tick_count_state,
            sumState(tx_count) as total_tx_in_ticks_state,
            sumState(log_count) as total_logs_in_ticks_state,
            minState(tick_number) as first_tick_state,
            maxState(tick_number) as last_tick_state,
            minState(timestamp) as start_time_state,
            maxState(timestamp) as end_time_state
        FROM {DatabaseName}.ticks
        GROUP BY epoch
        """,

        // Epoch sender stats
        $"""
        CREATE MATERIALIZED VIEW IF NOT EXISTS {DatabaseName}.epoch_sender_stats
        ENGINE = AggregatingMergeTree()
        ORDER BY epoch
        AS SELECT
            epoch,
            uniqState(from_address) as sender_addresses_state
        FROM {DatabaseName}.transactions
        GROUP BY epoch
        """,

        // Epoch receiver stats
        $"""
        CREATE MATERIALIZED VIEW IF NOT EXISTS {DatabaseName}.epoch_receiver_stats
        ENGINE = AggregatingMergeTree()
        ORDER BY epoch
        AS SELECT
            epoch,
            uniqState(to_address) as receiver_addresses_state
        FROM {DatabaseName}.transactions
        WHERE to_address != ''
        GROUP BY epoch
        """,

        // Epoch stats table
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.epoch_stats (
            epoch UInt32,
            tick_count UInt64,
            first_tick UInt64,
            last_tick UInt64,
            start_time DateTime64(3),
            end_time DateTime64(3),
            tx_count UInt64,
            total_volume UInt128,
            unique_senders UInt64,
            unique_receivers UInt64,
            active_addresses UInt64,
            transfer_count UInt64,
            qu_transferred UInt128,
            asset_transfer_count UInt64,
            updated_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(updated_at)
        ORDER BY epoch
        """,

        // Address first seen
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.address_first_seen (
            address String,
            first_epoch UInt32,
            first_tick UInt64,
            first_timestamp DateTime64(3),
            created_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(created_at)
        ORDER BY address
        """,

        // MV: address first seen from senders
        $"""
        CREATE MATERIALIZED VIEW IF NOT EXISTS {DatabaseName}.mv_address_first_seen_from
        TO {DatabaseName}.address_first_seen
        AS SELECT
            from_address as address,
            min(epoch) as first_epoch,
            min(tick_number) as first_tick,
            min(timestamp) as first_timestamp,
            now64(3) as created_at
        FROM {DatabaseName}.transactions
        WHERE from_address != ''
        GROUP BY from_address
        """,

        // MV: address first seen from receivers
        $"""
        CREATE MATERIALIZED VIEW IF NOT EXISTS {DatabaseName}.mv_address_first_seen_to
        TO {DatabaseName}.address_first_seen
        AS SELECT
            to_address as address,
            min(epoch) as first_epoch,
            min(tick_number) as first_tick,
            min(timestamp) as first_timestamp,
            now64(3) as created_at
        FROM {DatabaseName}.transactions
        WHERE to_address != ''
        GROUP BY to_address
        """,

        // Epoch tx size stats
        $"""
        CREATE MATERIALIZED VIEW IF NOT EXISTS {DatabaseName}.epoch_tx_size_stats
        ENGINE = AggregatingMergeTree()
        ORDER BY epoch
        AS SELECT
            epoch,
            countState() as tx_count_state,
            sumState(amount) as total_volume_state,
            avgState(amount) as avg_tx_size_state,
            quantileState(0.5)(amount) as median_state
        FROM {DatabaseName}.logs
        WHERE log_type = 0
        GROUP BY epoch
        """,

        // Daily tx size stats
        $"""
        CREATE MATERIALIZED VIEW IF NOT EXISTS {DatabaseName}.daily_tx_size_stats
        ENGINE = AggregatingMergeTree()
        ORDER BY date
        AS SELECT
            toDate(timestamp) as date,
            countState() as tx_count_state,
            sumState(amount) as total_volume_state,
            avgState(amount) as avg_tx_size_state,
            quantileState(0.5)(amount) as median_state
        FROM {DatabaseName}.logs
        WHERE log_type = 0
        GROUP BY date
        """,

        // Balance snapshots
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.balance_snapshots (
            address String CODEC(LZ4HC),
            epoch UInt32 CODEC(DoubleDelta, LZ4),
            tick_number UInt64 CODEC(DoubleDelta, LZ4),
            balance Int64 CODEC(T64, LZ4),
            incoming_amount UInt64 CODEC(T64, LZ4),
            outgoing_amount UInt64 CODEC(T64, LZ4),
            incoming_transfer_count UInt32 CODEC(LZ4),
            outgoing_transfer_count UInt32 CODEC(LZ4),
            latest_incoming_tick UInt32 CODEC(LZ4),
            latest_outgoing_tick UInt32 CODEC(LZ4),
            imported_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(imported_at)
        PARTITION BY epoch
        ORDER BY (epoch, address)
        """,

        $"ALTER TABLE {DatabaseName}.balance_snapshots ADD INDEX IF NOT EXISTS idx_address address TYPE bloom_filter GRANULARITY 4",

        // Spectrum imports
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.spectrum_imports (
            epoch UInt32,
            tick_number UInt64,
            address_count UInt64,
            total_balance UInt128,
            file_size UInt64,
            import_duration_ms UInt32,
            imported_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(imported_at)
        ORDER BY epoch
        """,

        // Asset snapshots (from universe file imports)
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.asset_snapshots (
            epoch UInt32 CODEC(DoubleDelta, LZ4),
            asset_name String CODEC(LZ4),
            issuer_address String CODEC(LZ4),
            holder_address String CODEC(LZ4),
            record_type String CODEC(LZ4),
            managing_contract_index UInt16 CODEC(LZ4),
            issuance_index UInt32 CODEC(LZ4),
            number_of_shares Int64 CODEC(T64, LZ4),
            number_of_decimal_places Int8 CODEC(LZ4),
            imported_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(imported_at)
        PARTITION BY epoch
        ORDER BY (epoch, asset_name, issuer_address, holder_address, record_type)
        """,

        // Universe imports tracking
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.universe_imports (
            epoch UInt32,
            tick_number UInt64,
            issuance_count UInt64,
            ownership_count UInt64,
            possession_count UInt64,
            file_size UInt64,
            import_duration_ms UInt32,
            imported_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(imported_at)
        ORDER BY epoch
        """,

        // Holder distribution history
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.holder_distribution_history (
            epoch UInt32,
            snapshot_at DateTime64(3) DEFAULT now64(3),
            tick_start UInt64 DEFAULT 0,
            tick_end UInt64 DEFAULT 0,
            whale_count UInt64,
            large_count UInt64,
            medium_count UInt64,
            small_count UInt64,
            micro_count UInt64,
            whale_balance UInt128,
            large_balance UInt128,
            medium_balance UInt128,
            small_balance UInt128,
            micro_balance UInt128,
            total_holders UInt64,
            total_balance UInt128,
            top10_balance UInt128,
            top50_balance UInt128,
            top100_balance UInt128,
            data_source String DEFAULT 'transfers'
        ) ENGINE = ReplacingMergeTree(snapshot_at)
        ORDER BY (epoch, snapshot_at)
        """,

        // Epoch metadata
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.epoch_meta (
            epoch UInt32,
            initial_tick UInt64,
            end_tick UInt64,
            end_tick_start_log_id UInt64,
            end_tick_end_log_id UInt64,
            is_complete UInt8 DEFAULT 0,
            tick_count UInt64 DEFAULT 0,
            empty_tick_count UInt64 DEFAULT 0,
            tx_count UInt64 DEFAULT 0,
            total_volume UInt128 DEFAULT 0,
            active_addresses UInt64 DEFAULT 0,
            transfer_count UInt64 DEFAULT 0,
            qu_transferred UInt128 DEFAULT 0,
            start_time DateTime64(3) DEFAULT 0,
            end_time DateTime64(3) DEFAULT 0,
            asset_transfer_count UInt64 DEFAULT 0,
            updated_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(updated_at)
        ORDER BY epoch
        """,

        // Migration: add stat columns to existing epoch_meta table
        $"ALTER TABLE {DatabaseName}.epoch_meta ADD COLUMN IF NOT EXISTS tick_count UInt64 DEFAULT 0 AFTER is_complete",
        $"ALTER TABLE {DatabaseName}.epoch_meta ADD COLUMN IF NOT EXISTS empty_tick_count UInt64 DEFAULT 0 AFTER tick_count",
        $"ALTER TABLE {DatabaseName}.epoch_meta ADD COLUMN IF NOT EXISTS tx_count UInt64 DEFAULT 0 AFTER empty_tick_count",
        $"ALTER TABLE {DatabaseName}.epoch_meta ADD COLUMN IF NOT EXISTS total_volume UInt128 DEFAULT 0 AFTER tx_count",
        $"ALTER TABLE {DatabaseName}.epoch_meta ADD COLUMN IF NOT EXISTS active_addresses UInt64 DEFAULT 0 AFTER total_volume",
        $"ALTER TABLE {DatabaseName}.epoch_meta ADD COLUMN IF NOT EXISTS transfer_count UInt64 DEFAULT 0 AFTER active_addresses",
        $"ALTER TABLE {DatabaseName}.epoch_meta ADD COLUMN IF NOT EXISTS qu_transferred UInt128 DEFAULT 0 AFTER transfer_count",
        // Snapshot of the first/last good tick timestamps and asset transfer count.
        // Storing them avoids JOINs against the heavy materialized views on the read path
        // and shields the page from the "1999-11-30" sentinel timestamps that come from
        // bad-data ticks (we filter timestamp > '2020-01-01' when computing).
        $"ALTER TABLE {DatabaseName}.epoch_meta ADD COLUMN IF NOT EXISTS start_time DateTime64(3) DEFAULT 0 AFTER qu_transferred",
        $"ALTER TABLE {DatabaseName}.epoch_meta ADD COLUMN IF NOT EXISTS end_time DateTime64(3) DEFAULT 0 AFTER start_time",
        $"ALTER TABLE {DatabaseName}.epoch_meta ADD COLUMN IF NOT EXISTS asset_transfer_count UInt64 DEFAULT 0 AFTER end_time",
        // Count of qubic puzzle-mining solution transactions
        // (input_type = 2, to_address = burn) submitted in the epoch.
        $"ALTER TABLE {DatabaseName}.epoch_meta ADD COLUMN IF NOT EXISTS solution_count UInt64 DEFAULT 0 AFTER asset_transfer_count",

        // Network stats history
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.network_stats_history (
            epoch UInt32,
            snapshot_at DateTime64(3) DEFAULT now64(3),
            tick_start UInt64 DEFAULT 0,
            tick_end UInt64 DEFAULT 0,
            total_transactions UInt64,
            total_transfers UInt64,
            total_volume UInt128,
            unique_senders UInt64,
            unique_receivers UInt64,
            total_active_addresses UInt64,
            new_addresses UInt64,
            returning_addresses UInt64,
            exchange_inflow_volume UInt128,
            exchange_inflow_count UInt64,
            exchange_outflow_volume UInt128,
            exchange_outflow_count UInt64,
            exchange_net_flow Int128,
            sc_call_count UInt64,
            sc_unique_callers UInt64,
            avg_tx_size Float64,
            median_tx_size Float64,
            new_users_100m_plus UInt64 DEFAULT 0,
            new_users_1b_plus UInt64 DEFAULT 0,
            new_users_10b_plus UInt64 DEFAULT 0
        ) ENGINE = ReplacingMergeTree(snapshot_at)
        ORDER BY (epoch, snapshot_at)
        """,

        // Burn stats history (4-hour snapshots)
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.burn_stats_history (
            epoch UInt32,
            snapshot_at DateTime64(3) DEFAULT now64(3),
            tick_start UInt64 DEFAULT 0,
            tick_end UInt64 DEFAULT 0,
            total_burned UInt64,
            burn_count UInt64,
            burn_amount UInt64,
            dust_burn_count UInt64,
            dust_burned UInt64,
            transfer_burn_count UInt64,
            transfer_burned UInt64,
            unique_burners UInt64,
            largest_burn UInt64,
            cumulative_burned UInt64
        ) ENGINE = ReplacingMergeTree(snapshot_at)
        ORDER BY (epoch, snapshot_at)
        """,

        // Computors
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.computors (
            epoch UInt32,
            address String,
            computor_index UInt16,
            created_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(created_at)
        ORDER BY (epoch, computor_index)
        """,

        $"ALTER TABLE {DatabaseName}.computors ADD INDEX IF NOT EXISTS idx_computor_address address TYPE bloom_filter GRANULARITY 4",

        // Computor imports
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.computor_imports (
            epoch UInt32,
            computor_count UInt16,
            imported_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(imported_at)
        ORDER BY epoch
        """,

        // Flow hops
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.flow_hops (
            epoch UInt32 CODEC(DoubleDelta, LZ4),
            emission_epoch UInt32 CODEC(DoubleDelta, LZ4),
            tick_number UInt64 CODEC(DoubleDelta, LZ4),
            timestamp DateTime64(3) CODEC(Delta, LZ4),
            tx_hash String CODEC(LZ4HC),
            source_address String CODEC(LZ4HC),
            dest_address String CODEC(LZ4HC),
            amount UInt64 CODEC(T64, LZ4),
            origin_address String CODEC(LZ4HC),
            origin_type String CODEC(LZ4),
            hop_level UInt8 CODEC(LZ4),
            dest_type String DEFAULT '' CODEC(LZ4),
            dest_label String DEFAULT '' CODEC(LZ4),
            created_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(created_at)
        PARTITION BY emission_epoch
        ORDER BY (emission_epoch, origin_address, hop_level, tick_number, tx_hash, dest_address)
        """,

        $"ALTER TABLE {DatabaseName}.flow_hops ADD INDEX IF NOT EXISTS idx_flow_emission_epoch emission_epoch TYPE minmax GRANULARITY 4",
        $"ALTER TABLE {DatabaseName}.flow_hops ADD INDEX IF NOT EXISTS idx_flow_origin origin_address TYPE bloom_filter GRANULARITY 4",
        $"ALTER TABLE {DatabaseName}.flow_hops ADD INDEX IF NOT EXISTS idx_flow_dest dest_address TYPE bloom_filter GRANULARITY 4",
        $"ALTER TABLE {DatabaseName}.flow_hops ADD INDEX IF NOT EXISTS idx_flow_origin_type origin_type TYPE set(10) GRANULARITY 4",
        $"ALTER TABLE {DatabaseName}.flow_hops ADD INDEX IF NOT EXISTS idx_flow_dest_type dest_type TYPE set(10) GRANULARITY 4",

        // Miner flow stats
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.miner_flow_stats (
            epoch UInt32,
            snapshot_at DateTime64(3),
            tick_start UInt64,
            tick_end UInt64,
            emission_epoch UInt32,
            total_emission Decimal(38, 0),
            computor_count UInt16,
            total_outflow Decimal(38, 0),
            outflow_tx_count UInt64,
            flow_to_exchange_direct Decimal(38, 0),
            flow_to_exchange_1hop Decimal(38, 0),
            flow_to_exchange_2hop Decimal(38, 0),
            flow_to_exchange_3plus Decimal(38, 0),
            flow_to_exchange_total Decimal(38, 0),
            flow_to_exchange_count UInt64,
            flow_to_other Decimal(38, 0),
            miner_net_position Decimal(38, 0),
            hop_1_volume Decimal(38, 0),
            hop_2_volume Decimal(38, 0),
            hop_3_volume Decimal(38, 0),
            hop_4_plus_volume Decimal(38, 0),
            data_source String DEFAULT 'tick_window'
        ) ENGINE = ReplacingMergeTree(snapshot_at)
        ORDER BY (epoch, emission_epoch, snapshot_at)
        """,

        // Flow tracking addresses
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.flow_tracking_addresses (
            address String,
            address_type String,
            epoch UInt32 DEFAULT 0,
            label String DEFAULT '',
            enabled UInt8 DEFAULT 1,
            created_at DateTime64(3) DEFAULT now64(3),
            updated_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(updated_at)
        ORDER BY (address_type, address)
        """,

        $"ALTER TABLE {DatabaseName}.flow_tracking_addresses ADD INDEX IF NOT EXISTS idx_fta_type address_type TYPE set(10) GRANULARITY 4",

        // Computor emissions
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.computor_emissions (
            epoch UInt32,
            computor_index UInt16,
            address String,
            emission_amount Decimal(38, 0),
            emission_tick UInt64,
            emission_timestamp DateTime64(3),
            created_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(created_at)
        ORDER BY (epoch, computor_index)
        """,

        $"ALTER TABLE {DatabaseName}.computor_emissions ADD INDEX IF NOT EXISTS idx_emission_address address TYPE bloom_filter GRANULARITY 4",

        // Emission imports
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.emission_imports (
            epoch UInt32,
            computor_count UInt16,
            total_emission Decimal(38, 0),
            emission_tick UInt64,
            imported_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(imported_at)
        ORDER BY epoch
        """,

        // Flow tracking state (TTL: completed entries expire after 90 days)
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.flow_tracking_state (
            emission_epoch UInt32,
            address String CODEC(LZ4HC),
            origin_address String CODEC(LZ4HC),
            address_type String CODEC(LZ4),
            received_amount Decimal(38, 0),
            sent_amount Decimal(38, 0),
            pending_amount Decimal(38, 0),
            hop_level UInt8,
            last_tick UInt64,
            is_terminal UInt8 DEFAULT 0,
            is_complete UInt8 DEFAULT 0,
            created_at DateTime64(3) DEFAULT now64(3),
            updated_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(updated_at)
        ORDER BY (emission_epoch, address, origin_address)
        TTL toDateTime(updated_at) + INTERVAL 90 DAY WHERE is_complete = 1
        """,

        $"ALTER TABLE {DatabaseName}.flow_tracking_state ADD INDEX IF NOT EXISTS idx_fts_pending (emission_epoch, is_complete) TYPE set(2) GRANULARITY 4",

        // Custom flow tracking: job registry
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.custom_flow_jobs (
            job_id String CODEC(LZ4HC),
            alias String DEFAULT '' CODEC(LZ4HC),
            start_tick UInt64 CODEC(DoubleDelta, LZ4),
            addresses Array(String),
            balances Array(UInt64),
            max_hops UInt8 DEFAULT 10,
            status String DEFAULT 'pending' CODEC(LZ4),
            last_processed_tick UInt64 DEFAULT 0 CODEC(DoubleDelta, LZ4),
            total_hops_recorded UInt64 DEFAULT 0,
            total_terminal_amount Decimal(38, 0) DEFAULT 0,
            total_pending_amount Decimal(38, 0) DEFAULT 0,
            error_message String DEFAULT '' CODEC(LZ4HC),
            created_at DateTime64(3) DEFAULT now64(3),
            updated_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(updated_at)
        ORDER BY job_id
        TTL toDateTime(updated_at) + INTERVAL 90 DAY
        """,

        // Custom flow tracking: hop records
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.custom_flow_hops (
            job_id String CODEC(LZ4HC),
            tick_number UInt64 CODEC(DoubleDelta, LZ4),
            timestamp DateTime64(3) CODEC(Delta, LZ4),
            tx_hash String CODEC(LZ4HC),
            source_address String CODEC(LZ4HC),
            dest_address String CODEC(LZ4HC),
            amount UInt64 CODEC(T64, LZ4),
            origin_address String CODEC(LZ4HC),
            hop_level UInt8 CODEC(LZ4),
            dest_type String DEFAULT '' CODEC(LZ4),
            dest_label String DEFAULT '' CODEC(LZ4),
            created_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(created_at)
        ORDER BY (job_id, origin_address, hop_level, tick_number, tx_hash, dest_address)
        TTL toDateTime(created_at) + INTERVAL 90 DAY
        """,

        $"ALTER TABLE {DatabaseName}.custom_flow_hops ADD INDEX IF NOT EXISTS idx_cfh_job job_id TYPE bloom_filter GRANULARITY 4",
        $"ALTER TABLE {DatabaseName}.custom_flow_hops ADD INDEX IF NOT EXISTS idx_cfh_origin origin_address TYPE bloom_filter GRANULARITY 4",
        $"ALTER TABLE {DatabaseName}.custom_flow_hops ADD INDEX IF NOT EXISTS idx_cfh_dest dest_address TYPE bloom_filter GRANULARITY 4",

        // Custom flow tracking: address tracking state
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.custom_flow_state (
            job_id String CODEC(LZ4HC),
            address String CODEC(LZ4HC),
            origin_address String CODEC(LZ4HC),
            address_type String CODEC(LZ4),
            received_amount Decimal(38, 0),
            sent_amount Decimal(38, 0),
            pending_amount Decimal(38, 0),
            hop_level UInt8,
            last_tick UInt64,
            is_terminal UInt8 DEFAULT 0,
            is_complete UInt8 DEFAULT 0,
            created_at DateTime64(3) DEFAULT now64(3),
            updated_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(updated_at)
        ORDER BY (job_id, address, origin_address)
        TTL toDateTime(updated_at) + INTERVAL 90 DAY
        """,

        $"ALTER TABLE {DatabaseName}.custom_flow_state ADD INDEX IF NOT EXISTS idx_cfs_pending (job_id, is_complete) TYPE set(2) GRANULARITY 4",

        // Push notification subscriptions
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.push_subscriptions (
            subscription_id String CODEC(LZ4HC),
            endpoint String CODEC(LZ4HC),
            p256dh String CODEC(LZ4HC),
            auth String CODEC(LZ4HC),
            addresses Array(String),
            events Array(String),
            large_transfer_threshold UInt64 DEFAULT 1000000000,
            balance_min_threshold UInt64 DEFAULT 0,
            balance_max_threshold UInt64 DEFAULT 0,
            created_at DateTime64(3) DEFAULT now64(3),
            updated_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(updated_at)
        ORDER BY subscription_id
        TTL toDateTime(updated_at) + INTERVAL 90 DAY
        """,

        $"ALTER TABLE {DatabaseName}.push_subscriptions ADD COLUMN IF NOT EXISTS balance_min_threshold UInt64 DEFAULT 0",
        $"ALTER TABLE {DatabaseName}.push_subscriptions ADD COLUMN IF NOT EXISTS balance_max_threshold UInt64 DEFAULT 0",

        $"ALTER TABLE {DatabaseName}.push_subscriptions ADD INDEX IF NOT EXISTS idx_push_endpoint endpoint TYPE bloom_filter GRANULARITY 4",

        // Notification log (tracks what was sent to avoid duplicates)
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.notification_log (
            subscription_id String CODEC(LZ4HC),
            address String CODEC(LZ4HC),
            tick_number UInt64 CODEC(DoubleDelta, LZ4),
            event_type String CODEC(LZ4),
            amount UInt64 CODEC(T64, LZ4),
            sent_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = MergeTree
        ORDER BY (subscription_id, address, tick_number)
        TTL toDateTime(sent_at) + INTERVAL 7 DAY
        """,

        // Per-epoch emission breakdown (computed once per completed epoch, immutable)
        // Stores: computor total, ARB revenue, and each donation recipient amount
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.epoch_emission_stats (
            epoch UInt32,
            computor_emission Decimal(38, 0),
            computor_count UInt16,
            arb_revenue Decimal(38, 0),
            donation_total Decimal(38, 0),
            donations String DEFAULT '[]',
            created_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(created_at)
        ORDER BY epoch
        """,

        // Qearn per-epoch stats (computed once per epoch, immutable)
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.qearn_epoch_stats (
            epoch UInt32,
            total_burned UInt64,
            burn_count UInt64,
            total_input UInt64,
            input_count UInt64,
            total_output UInt64,
            output_count UInt64,
            unique_lockers UInt64,
            unique_unlockers UInt64,
            created_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(created_at)
        ORDER BY epoch
        """,

        // CCF (Computor Controlled Fund) one-time transfers persisted from contract polling
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.ccf_transfers (
            tick UInt32 CODEC(DoubleDelta, LZ4),
            epoch UInt32 CODEC(DoubleDelta, LZ4),
            destination String CODEC(LZ4),
            url String CODEC(LZ4),
            amount Int64 CODEC(LZ4),
            success UInt8 CODEC(LZ4),
            created_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(created_at)
        PARTITION BY epoch
        ORDER BY (tick, destination, amount)
        """,

        // CCF regular (subscription) payments persisted from contract polling
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.ccf_regular_payments (
            tick UInt32 CODEC(DoubleDelta, LZ4),
            epoch UInt32 CODEC(DoubleDelta, LZ4),
            destination String CODEC(LZ4),
            url String CODEC(LZ4),
            amount Int64 CODEC(LZ4),
            period_index Int32 CODEC(LZ4),
            success UInt8 CODEC(LZ4),
            created_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(created_at)
        PARTITION BY epoch
        ORDER BY (tick, destination, period_index)
        """,

        // Per-epoch computor revenue (recomputed periodically for current epoch)
        // Stores summary + JSON array of per-computor scores/factors/revenue
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.computor_revenue (
            epoch UInt32,
            computor_count UInt16,
            issuance_rate Int64,
            tx_quorum_score UInt64,
            vote_quorum_score UInt64,
            mining_quorum_score UInt64,
            -- V2 additions: oracle quorum + active formula (1 = V1 multiplicative, 2 = V2 additive bonus)
            oracle_quorum_score UInt64 DEFAULT 0,
            active_formula UInt8 DEFAULT 1,
            total_computor_revenue Int64,
            arb_revenue Int64,
            computors String DEFAULT '[]',
            -- Highest indexed tick the snapshot was computed against ("valid up to").
            data_tick UInt64 DEFAULT 0,
            created_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(created_at)
        ORDER BY epoch
        """,
        // Best-effort migration for existing deployments (DEFAULT only applies to NEW columns,
        // but ALTER TABLE ADD COLUMN IF NOT EXISTS is a no-op when already present).
        $"ALTER TABLE {DatabaseName}.computor_revenue ADD COLUMN IF NOT EXISTS oracle_quorum_score UInt64 DEFAULT 0",
        $"ALTER TABLE {DatabaseName}.computor_revenue ADD COLUMN IF NOT EXISTS active_formula UInt8 DEFAULT 1",
        $"ALTER TABLE {DatabaseName}.computor_revenue ADD COLUMN IF NOT EXISTS data_tick UInt64 DEFAULT 0",
        // Mirrors core's REVENUE_DOGE_DISABLED compile-time switch — set when the
        // DOGE share pipeline has stopped contributing (all packets zero for the
        // epoch). Lets the frontend show "disabled" instead of a sea of 0%.
        $"ALTER TABLE {DatabaseName}.computor_revenue ADD COLUMN IF NOT EXISTS mining_disabled UInt8 DEFAULT 0",

        // Contract reserve history. Snapshots the live QU balance of every known
        // smart contract every ~10 minutes (configurable via the analytics service).
        // The balance is what funds future execution-fee deductions, so the trend
        // gives an indication of how fast a contract is burning its reserve.
        // TTL drops rows older than ~31 days so the table stays small.
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.contract_reserve_history (
            timestamp DateTime64(3) CODEC(Delta, LZ4),
            contract_index UInt16 CODEC(LZ4),
            address String CODEC(LZ4HC),
            -- Reserve is sint64 in qubic core (QUtil.QueryFeeReserve); UInt64 here
            -- since negatives shouldn't occur. T64+LZ4 is much more compact than
            -- UInt128, which would also disallow T64 entirely.
            balance UInt64 CODEC(T64, LZ4),
            created_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = MergeTree()
        PARTITION BY toYYYYMM(timestamp)
        ORDER BY (contract_index, timestamp)
        TTL toDateTime(timestamp) + INTERVAL 31 DAY DELETE
        """,

        // Tick vote snapshots (accumulated votes per 676-tick window)
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.tick_votes (
            epoch UInt32 CODEC(DoubleDelta, LZ4),
            tick UInt64 CODEC(DoubleDelta, LZ4),
            computor_index UInt16 CODEC(LZ4),
            accumulated_votes UInt64 CODEC(LZ4),
            created_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(created_at)
        PARTITION BY epoch
        ORDER BY (epoch, tick, computor_index)
        """,

        // Persisted reward distributions (computed once per completed epoch)
        // Saves us from re-running the expensive START/END marker join on every API call.
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.reward_distributions (
            epoch UInt32 CODEC(DoubleDelta, LZ4),
            contract_address String CODEC(LZ4HC),
            tick_number UInt64 CODEC(DoubleDelta, LZ4),
            total_amount UInt64 CODEC(LZ4),
            transfer_count UInt32 CODEC(LZ4),
            timestamp DateTime64(3) CODEC(Delta, LZ4),
            computed_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(computed_at)
        PARTITION BY epoch
        ORDER BY (epoch, contract_address, tick_number)
        """,

        // Execution fee reports — one row per (computor, contract) per phase.
        // Parsed from input_type=9 transactions (ExecutionFeeReportPayload).
        // Used to visualize what fees each computor reported and how the
        // network's 2/3-percentile consensus value was formed.
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.execution_fee_reports (
            epoch UInt32 CODEC(DoubleDelta, LZ4),
            phase_number UInt32 CODEC(DoubleDelta, LZ4),
            phase_tick UInt64 CODEC(DoubleDelta, LZ4),
            computor_index UInt16 CODEC(LZ4),
            contract_index UInt16 CODEC(LZ4),
            reported_fee UInt64 CODEC(LZ4),
            tx_hash String CODEC(LZ4HC),
            created_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(created_at)
        PARTITION BY epoch
        ORDER BY (epoch, phase_number, contract_index, computor_index)
        """,

        // Oracle query events — raw per-event log of oracle reply commits/reveals.
        // Parsed from input_type 6 (commit, multi-item) and 7 (reveal) transactions.
        // Used to analyze who-committed-when per query (the "race" for oracle revenue
        // points). Heavy table — pruned via the pruner DropPartitions rule beyond
        // currentEpoch-5; aggregate tables retain the long-term per-epoch summary.
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.oracle_query_events (
            epoch UInt32 CODEC(DoubleDelta, LZ4),
            query_id UInt64 CODEC(LZ4),
            computor_index UInt16 CODEC(LZ4),
            event_type UInt8 CODEC(LZ4),         -- 0=commit, 1=reveal
            tick_number UInt64 CODEC(DoubleDelta, LZ4),
            timestamp DateTime64(3) CODEC(Delta, LZ4),
            tx_hash String CODEC(LZ4HC),
            reply_digest String CODEC(LZ4HC),    -- 64 hex chars for commits, '' for reveals
            knowledge_proof String CODEC(LZ4HC), -- 64 hex chars for commits, '' for reveals
            created_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(created_at)
        PARTITION BY epoch
        ORDER BY (epoch, query_id, event_type, computor_index, tick_number)
        """,

        // Oracle query summary — one row per (epoch, query_id). Built from
        // oracle_query_events at end-of-epoch (or on-demand for current epoch).
        // Kept forever even after raw events are pruned.
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.oracle_query_summary (
            epoch UInt32 CODEC(DoubleDelta, LZ4),
            query_id UInt64 CODEC(LZ4),
            first_commit_tick UInt64 CODEC(DoubleDelta, LZ4),
            last_commit_tick UInt64 CODEC(DoubleDelta, LZ4),
            quorum_cutoff_tick UInt64 CODEC(DoubleDelta, LZ4),  -- tick at which 451st commit landed (0 if quorum not reached)
            total_commits UInt32 CODEC(LZ4),
            total_reveals UInt32 CODEC(LZ4),
            commits_in_quorum UInt32 CODEC(LZ4),    -- typically 451 + ties at the cutoff tick
            unique_committors UInt32 CODEC(LZ4),
            aggregated_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(aggregated_at)
        PARTITION BY toYYYYMM(aggregated_at)
        ORDER BY (epoch, query_id)
        """,

        // Oracle computor summary — one row per (epoch, computor_index).
        // Built from oracle_query_events at end-of-epoch. Kept forever.
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.oracle_computor_summary (
            epoch UInt32 CODEC(DoubleDelta, LZ4),
            computor_index UInt16 CODEC(LZ4),
            commit_count UInt32 CODEC(LZ4),
            reveal_count UInt32 CODEC(LZ4),
            estimated_points UInt32 CODEC(LZ4),     -- queries where this computor was within the in-quorum cutoff
            avg_tick_offset Float32 CODEC(LZ4),     -- avg ticks behind the first commit per query (lower = faster)
            participations UInt32 CODEC(LZ4),       -- distinct queries the computor committed to
            aggregated_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(aggregated_at)
        PARTITION BY toYYYYMM(aggregated_at)
        ORDER BY (epoch, computor_index)
        """,

        // Oracle KP verification — one row per (epoch, query_id) we've
        // verified. Lets the verifier skip already-checked queries on restart,
        // and gives a per-query "how many forgeries did we find" rollup.
        //
        // Background: every commit must include knowledge_proof = K12(reply || idx).
        // Once the reveal lands, we can recompute the expected KP for each commit
        // and detect "digest copied without knowing the reply" attempts.
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.oracle_kp_verifications (
            epoch UInt32 CODEC(DoubleDelta, LZ4),
            query_id UInt64 CODEC(LZ4),
            reply_data_size UInt16 CODEC(LZ4),
            expected_digest String CODEC(LZ4HC),         -- K12(reply_data) hex
            total_commits UInt32 CODEC(LZ4),
            matching_digest_count UInt32 CODEC(LZ4),     -- commits whose committed digest equals expected_digest
            matching_digest_kp_ok UInt32 CODEC(LZ4),     -- honest within matching_digest
            matching_digest_kp_forged UInt32 CODEC(LZ4), -- forged within matching_digest (smoking gun)
            verified_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(verified_at)
        PARTITION BY epoch
        ORDER BY (epoch, query_id)
        """,

        // Computor owner summary — one row per (epoch, owner). Snapshotted by
        // ComputorOwnerSummaryService once both the per-computor revenue
        // and the ownership mapping are present for the epoch. Keeps the
        // /by-owner endpoint cheap and provides a historical record for
        // owner-over-time analytics. Epoch-level totals are denormalized
        // onto every row so a single SELECT serves the whole DTO.
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.computor_owner_summary (
            epoch UInt32 CODEC(DoubleDelta, LZ4),
            owner String CODEC(LZ4HC),
            computor_count UInt32 CODEC(LZ4),
            total_revenue Int64 CODEC(LZ4),
            avg_revenue Float64 CODEC(LZ4),
            max_revenue Int64 CODEC(LZ4),
            min_revenue Int64 CODEC(LZ4),
            avg_mining_factor Float64 CODEC(LZ4),
            avg_doge_root_scaled Float64 CODEC(LZ4),
            computors_with_doge_mining UInt32 CODEC(LZ4),
            doge_points UInt64 CODEC(LZ4),
            doge_participation_percent Float64 CODEC(LZ4),
            -- Qubic mining: number of solution transactions (input_type=2)
            -- whose to_address matches one of the owner's computors. Tracks
            -- the legacy puzzle-solution stream separately from DOGE shares.
            qubic_solutions UInt64 CODEC(LZ4),
            qubic_solutions_percent Float64 CODEC(LZ4),
            computor_indices Array(UInt16) CODEC(LZ4),
            -- Epoch-level totals (same for every row in this partition):
            total_doge_points UInt64 CODEC(LZ4),
            total_qubic_solutions UInt64 CODEC(LZ4),
            computors_with_owner UInt32 CODEC(LZ4),
            computors_without_owner UInt32 CODEC(LZ4),
            total_attributed_revenue Int64 CODEC(LZ4),
            snapshotted_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(snapshotted_at)
        PARTITION BY epoch
        ORDER BY (epoch, owner)
        """,

        // Migration: qubic mining solution count + share were added after the
        // initial computor_owner_summary release. Must come AFTER the CREATE
        // TABLE statement above, otherwise the alter runs on a missing table.
        $"ALTER TABLE {DatabaseName}.computor_owner_summary ADD COLUMN IF NOT EXISTS qubic_solutions UInt64 DEFAULT 0",
        $"ALTER TABLE {DatabaseName}.computor_owner_summary ADD COLUMN IF NOT EXISTS qubic_solutions_percent Float64 DEFAULT 0",
        $"ALTER TABLE {DatabaseName}.computor_owner_summary ADD COLUMN IF NOT EXISTS total_qubic_solutions UInt64 DEFAULT 0",

        // Computor ownership — per-epoch mapping of computor identity → owner
        // label (e.g. "minerlab", "EPNH", "WIMN"). Source: fattydoge revenue
        // tracker. Polled periodically by ComputorOwnershipService; one row per
        // (epoch, identity) gets refreshed on each fetch (ReplacingMergeTree
        // keeps the newest by fetched_at).
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.computor_ownership (
            epoch UInt32 CODEC(DoubleDelta, LZ4),
            identity String CODEC(LZ4HC),
            owner String CODEC(LZ4HC),
            fetched_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(fetched_at)
        PARTITION BY epoch
        ORDER BY (epoch, identity)
        """,

        // Oracle KP forgeries — one row per detected forgery. A forgery is a
        // commit that (a) matched the eventual quorum digest, so it would have
        // earned a revenue point, but (b) had a knowledge_proof that doesn't
        // reproduce K12(reply || computor_index). That means the committer
        // copied the digest from a peer without actually knowing the reply —
        // the protocol drops it but it's evidence of a cheating attempt.
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.oracle_kp_forgeries (
            epoch UInt32 CODEC(DoubleDelta, LZ4),
            query_id UInt64 CODEC(LZ4),
            computor_index UInt16 CODEC(LZ4),
            committed_digest String CODEC(LZ4HC),
            committed_kp String CODEC(LZ4HC),
            expected_kp String CODEC(LZ4HC),
            tick_number UInt64 CODEC(DoubleDelta, LZ4),
            detected_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(detected_at)
        PARTITION BY epoch
        ORDER BY (epoch, query_id, computor_index)
        """,

        // ==================================================================
        // Proposals (GQMPROP + CCF)
        // ==================================================================

        // One row PER SetProposal TRANSACTION — all revisions preserved. Modeling
        // proposals as a tx sequence is important: a proposer can submit multiple
        // SetProposals to the same slot (edits) or clear the slot entirely by
        // sending SetProposal with payload epoch=0 (cancellation). The list view
        // dedupes by (epoch, contract, proposer) at query time using argMax to
        // show the current state; the detail view can walk the full history.
        //
        // ORDER BY includes `proposer_identity` before `proposal_tick` so different
        // proposers submitting in the same tick do NOT collide. Earlier versions
        // keyed just on `proposal_tick` and silently lost proposals when two hit
        // the same tick.
        // Type/class encoding follows qpi_proposals.h ProposalTypes.
        //
        // Union-shaped payload columns are stored flat and only populated for
        // the relevant class — everything else defaults to zero/empty:
        //   class == 0x0100 Transfer            → transfer_destination, transfer_amounts
        //   class == 0x0200 Variable            → variable_id, variable_values (or *_scalar_*)
        //   class == 0x0300 MultiVariables      → variable_id (packed), variable_values
        //   class == 0x0400 TransferInEpoch     → transfer_destination, transfer_amounts[0],
        //                                          transfer_in_epoch_target_epoch
        // CCF-only extension (SetProposal_input wraps ProposalDataYesNo with
        // subscription fields):
        //   is_subscription, subscription_weeks_per_period, subscription_amount_per_period,
        //   subscription_number_of_periods, subscription_start_epoch
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.proposals (
            epoch UInt32 CODEC(DoubleDelta, LZ4),
            contract_index UInt16 CODEC(LZ4),         -- 6=GQMPROP, 8=CCF
            proposal_tick UInt64 CODEC(DoubleDelta, LZ4),  -- primary key with (epoch, contract)
            proposal_index UInt16 CODEC(LZ4),         -- contract-assigned slot; best-effort (0xffff = unknown pre-reconciliation)
            proposal_type UInt16 CODEC(LZ4),          -- packed class|optionCount
            proposal_class UInt16 CODEC(LZ4),         -- upper byte of type: 0x0000/0x0100/0x0200/0x0300/0x0400
            option_count UInt8 CODEC(LZ4),            -- lower byte; 0 = scalar
            proposer_identity String CODEC(LZ4HC),    -- 60-char identity of tx sender (part of ORDER BY key)
            url String CODEC(LZ4HC),                  -- UTF-8, trimmed to first NUL (max 256 bytes)
            proposal_time DateTime64(3) CODEC(Delta, LZ4),
            tx_hash String CODEC(LZ4HC),

            is_cancelled UInt8 CODEC(LZ4),            -- 1 when payload epoch=0 → proposer cleared their slot

            transfer_destination String CODEC(LZ4HC),     -- 60-char identity ('' if not transfer)
            transfer_amounts Array(Int64) CODEC(LZ4),     -- [] if not transfer; 1..4 entries
            transfer_in_epoch_target_epoch UInt16 CODEC(LZ4),

            variable_id UInt64 CODEC(LZ4),
            variable_values Array(Int64) CODEC(LZ4),
            variable_scalar_min Int64 CODEC(LZ4),
            variable_scalar_max Int64 CODEC(LZ4),
            variable_scalar_proposed Int64 CODEC(LZ4),

            is_subscription UInt8 CODEC(LZ4),                     -- CCF only
            subscription_weeks_per_period UInt8 CODEC(LZ4),
            subscription_amount_per_period UInt64 CODEC(LZ4),
            subscription_number_of_periods UInt32 CODEC(LZ4),
            subscription_start_epoch UInt32 CODEC(LZ4),

            raw_input_hex String CODEC(LZ4HC),                    -- for future re-decoding
            created_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(created_at)
        PARTITION BY epoch
        ORDER BY (epoch, contract_index, proposer_identity, proposal_tick)
        """,

        // One row per Vote transaction. Voter identity is the tx sender; when
        // the sender maps to a computor in the epoch's computor set we also
        // record the 0..675 index. proposal_index/type/tick echo the wire vote
        // payload (ProposalSingleVoteDataV1). vote_value: 0..N-1 = option
        // (0 = "no change"), NO_VOTE_VALUE (0x8000000000000000) = withdraw,
        // otherwise scalar value.
        //
        // Multiple votes by the same voter are kept — ReplacingMergeTree does not
        // dedupe them because tick_number is part of the ORDER BY. The results
        // service picks the LATEST (max tick_number) per voter when tallying.
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.proposal_votes (
            epoch UInt32 CODEC(DoubleDelta, LZ4),
            contract_index UInt16 CODEC(LZ4),
            proposal_tick UInt64 CODEC(DoubleDelta, LZ4),         -- joins to proposals(proposal_tick)
            proposal_index UInt16 CODEC(LZ4),                     -- from vote payload
            proposal_type UInt16 CODEC(LZ4),
            voter_identity String CODEC(LZ4HC),
            computor_index Nullable(UInt16) CODEC(LZ4),
            tick_number UInt64 CODEC(DoubleDelta, LZ4),
            timestamp DateTime64(3) CODEC(Delta, LZ4),
            vote_value Int64 CODEC(LZ4),
            is_withdraw UInt8 CODEC(LZ4),
            option UInt8 CODEC(LZ4),                              -- when non-scalar; 0 if withdraw/scalar
            tx_hash String CODEC(LZ4HC),
            created_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(created_at)
        PARTITION BY epoch
        ORDER BY (epoch, contract_index, proposal_tick, voter_identity, tick_number)
        """,

        // One row per (epoch, contract_index, proposal_index) written by
        // ProposalResultsService after the epoch closes. Tallies are computed
        // from proposal_votes (latest vote per voter wins). `is_committed` is
        // the C++ threshold rule: GQMPROP → total_casted>=451 AND winning>225
        // AND winning_option>0 AND class in (Transfer, TransferInEpoch);
        // CCF   → total_casted>=451 AND yes>=no AND yes>225.
        // `transfer_verified` = for CCF only, we found a matching QUBIC
        // transfer near the finalization tick.
        $"""
        CREATE TABLE IF NOT EXISTS {DatabaseName}.proposal_results (
            epoch UInt32 CODEC(DoubleDelta, LZ4),
            contract_index UInt16 CODEC(LZ4),
            proposal_tick UInt64 CODEC(DoubleDelta, LZ4),
            proposal_index UInt16 CODEC(LZ4),             -- from votes; 0xffff if no votes
            total_authorized UInt32 CODEC(LZ4),           -- always 676
            total_casted UInt32 CODEC(LZ4),
            option_counts Array(UInt32) CODEC(LZ4),       -- indexed by option
            yes_count UInt32 CODEC(LZ4),                  -- convenience for YesNo
            no_count UInt32 CODEC(LZ4),
            winning_option UInt8 CODEC(LZ4),              -- 0xff = no winner
            threshold_met UInt8 CODEC(LZ4),
            is_committed UInt8 CODEC(LZ4),
            transfer_verified UInt8 CODEC(LZ4),           -- CCF: found matching tx; else 0
            transfer_verification_tx String CODEC(LZ4HC), -- tx hash of matched transfer, if any
            snapshotted_at DateTime64(3) DEFAULT now64(3)
        ) ENGINE = ReplacingMergeTree(snapshotted_at)
        PARTITION BY epoch
        ORDER BY (epoch, contract_index, proposal_tick)
        """,
    ];

    /// <summary>
    /// Tables that need migration to add PARTITION BY epoch and codecs.
    /// Each entry: (table_name, create_new_table_ddl).
    /// The migration process for each table:
    ///   1. CREATE TABLE {table}_new ... (with partitioning + codecs)
    ///   2. INSERT INTO {table}_new SELECT * FROM {table}
    ///   3. RENAME TABLE {table} TO {table}_old, {table}_new TO {table}
    ///   4. DROP TABLE {table}_old (after verification)
    /// </summary>
    public static IReadOnlyList<(string TableName, string CreateNewTableDdl)> GetPartitionMigrations() =>
    [
        ("ticks", $"""
            CREATE TABLE IF NOT EXISTS {DatabaseName}.ticks_new (
                tick_number UInt64 CODEC(DoubleDelta, LZ4),
                epoch UInt32 CODEC(DoubleDelta, LZ4),
                timestamp DateTime64(3) CODEC(Delta, LZ4),
                tx_count UInt32 CODEC(LZ4),
                tx_count_filtered UInt32 CODEC(LZ4),
                log_count UInt32 CODEC(LZ4),
                log_count_filtered UInt32 CODEC(LZ4),
                created_at DateTime64(3) DEFAULT now64(3),
                is_empty UInt8 DEFAULT 0 CODEC(LZ4)
            ) ENGINE = ReplacingMergeTree(created_at)
            PARTITION BY epoch
            ORDER BY tick_number
            """),

        ("transactions", $"""
            CREATE TABLE IF NOT EXISTS {DatabaseName}.transactions_new (
                hash String CODEC(LZ4HC),
                tick_number UInt64 CODEC(DoubleDelta, LZ4),
                epoch UInt32 CODEC(DoubleDelta, LZ4),
                from_address String CODEC(LZ4HC),
                to_address String CODEC(LZ4HC),
                amount UInt64 CODEC(T64, LZ4),
                input_type UInt16 CODEC(LZ4),
                input_data String CODEC(LZ4HC),
                executed UInt8 CODEC(LZ4),
                log_id_from Int32 CODEC(LZ4),
                log_id_length UInt16 CODEC(LZ4),
                timestamp DateTime64(3) CODEC(Delta, LZ4),
                created_at DateTime64(3) DEFAULT now64(3)
            ) ENGINE = ReplacingMergeTree(created_at)
            PARTITION BY epoch
            ORDER BY (tick_number, hash)
            """),

        ("logs", $"""
            CREATE TABLE IF NOT EXISTS {DatabaseName}.logs_new (
                tick_number UInt64 CODEC(DoubleDelta, LZ4),
                epoch UInt32 CODEC(DoubleDelta, LZ4),
                log_id UInt32 CODEC(DoubleDelta, LZ4),
                log_type UInt8 CODEC(LZ4),
                tx_hash String CODEC(LZ4HC),
                input_type UInt16 CODEC(LZ4),
                source_address String CODEC(LZ4HC),
                dest_address String CODEC(LZ4HC),
                amount UInt64 CODEC(T64, LZ4),
                asset_name String CODEC(LZ4HC),
                raw_data String CODEC(LZ4HC),
                timestamp DateTime64(3) CODEC(Delta, LZ4),
                created_at DateTime64(3) DEFAULT now64(3)
            ) ENGINE = ReplacingMergeTree(created_at)
            PARTITION BY epoch
            ORDER BY (tick_number, log_id)
            """),

        ("balance_snapshots", $"""
            CREATE TABLE IF NOT EXISTS {DatabaseName}.balance_snapshots_new (
                address String CODEC(LZ4HC),
                epoch UInt32 CODEC(DoubleDelta, LZ4),
                tick_number UInt64 CODEC(DoubleDelta, LZ4),
                balance Int64 CODEC(T64, LZ4),
                incoming_amount UInt64 CODEC(T64, LZ4),
                outgoing_amount UInt64 CODEC(T64, LZ4),
                incoming_transfer_count UInt32 CODEC(LZ4),
                outgoing_transfer_count UInt32 CODEC(LZ4),
                latest_incoming_tick UInt32 CODEC(LZ4),
                latest_outgoing_tick UInt32 CODEC(LZ4),
                imported_at DateTime64(3) DEFAULT now64(3)
            ) ENGINE = ReplacingMergeTree(imported_at)
            PARTITION BY epoch
            ORDER BY (epoch, address)
            """),

        ("flow_hops", $"""
            CREATE TABLE IF NOT EXISTS {DatabaseName}.flow_hops_new (
                epoch UInt32 CODEC(DoubleDelta, LZ4),
                emission_epoch UInt32 CODEC(DoubleDelta, LZ4),
                tick_number UInt64 CODEC(DoubleDelta, LZ4),
                timestamp DateTime64(3) CODEC(Delta, LZ4),
                tx_hash String CODEC(LZ4HC),
                source_address String CODEC(LZ4HC),
                dest_address String CODEC(LZ4HC),
                amount UInt64 CODEC(T64, LZ4),
                origin_address String CODEC(LZ4HC),
                origin_type String CODEC(LZ4),
                hop_level UInt8 CODEC(LZ4),
                dest_type String DEFAULT '' CODEC(LZ4),
                dest_label String DEFAULT '' CODEC(LZ4),
                created_at DateTime64(3) DEFAULT now64(3)
            ) ENGINE = ReplacingMergeTree(created_at)
            PARTITION BY emission_epoch
            ORDER BY (emission_epoch, origin_address, hop_level, tick_number, tx_hash, dest_address)
            """),

        ("flow_tracking_state", $"""
            CREATE TABLE IF NOT EXISTS {DatabaseName}.flow_tracking_state_new (
                emission_epoch UInt32,
                address String CODEC(LZ4HC),
                origin_address String CODEC(LZ4HC),
                address_type String CODEC(LZ4),
                received_amount Decimal(38, 0),
                sent_amount Decimal(38, 0),
                pending_amount Decimal(38, 0),
                hop_level UInt8,
                last_tick UInt64,
                is_terminal UInt8 DEFAULT 0,
                is_complete UInt8 DEFAULT 0,
                created_at DateTime64(3) DEFAULT now64(3),
                updated_at DateTime64(3) DEFAULT now64(3)
            ) ENGINE = ReplacingMergeTree(updated_at)
            ORDER BY (emission_epoch, address, origin_address)
            TTL toDateTime(updated_at) + INTERVAL 90 DAY WHERE is_complete = 1
            """),
    ];

    /// <summary>
    /// Materialized views that need to be dropped before migrating tables they reference.
    /// They will be recreated by the application's schema bootstrap on next startup.
    /// </summary>
    private static readonly string[] MaterializedViewsToDrop =
    [
        "daily_tx_volume", "hourly_activity", "epoch_tx_stats",
        "epoch_sender_stats", "epoch_receiver_stats",
        "mv_address_first_seen_from", "mv_address_first_seen_to",
        "daily_log_stats", "epoch_transfer_stats", "epoch_transfer_by_type",
        "epoch_tick_stats", "epoch_tx_size_stats", "daily_tx_size_stats"
    ];

    /// <summary>
    /// Per-table secondary indexes that need to be re-added after the rename swap.
    /// Maps table name -> list of ALTER TABLE ADD INDEX statements.
    /// </summary>
    private static IReadOnlyDictionary<string, string[]> GetSecondaryIndexesByTable() =>
        new Dictionary<string, string[]>
        {
            ["transactions"] =
            [
                $"ALTER TABLE {DatabaseName}.transactions ADD INDEX IF NOT EXISTS idx_from from_address TYPE bloom_filter GRANULARITY 4;",
                $"ALTER TABLE {DatabaseName}.transactions ADD INDEX IF NOT EXISTS idx_to to_address TYPE bloom_filter GRANULARITY 4;",
                $"ALTER TABLE {DatabaseName}.transactions ADD INDEX IF NOT EXISTS idx_hash hash TYPE bloom_filter GRANULARITY 4;",
            ],
            ["logs"] =
            [
                $"ALTER TABLE {DatabaseName}.logs ADD INDEX IF NOT EXISTS idx_source source_address TYPE bloom_filter GRANULARITY 4;",
                $"ALTER TABLE {DatabaseName}.logs ADD INDEX IF NOT EXISTS idx_dest dest_address TYPE bloom_filter GRANULARITY 4;",
                $"ALTER TABLE {DatabaseName}.logs ADD INDEX IF NOT EXISTS idx_type log_type TYPE set(20) GRANULARITY 4;",
                $"ALTER TABLE {DatabaseName}.logs ADD INDEX IF NOT EXISTS idx_tx_hash tx_hash TYPE bloom_filter GRANULARITY 4;",
            ],
            ["balance_snapshots"] =
            [
                $"ALTER TABLE {DatabaseName}.balance_snapshots ADD INDEX IF NOT EXISTS idx_address address TYPE bloom_filter GRANULARITY 4;",
            ],
            ["flow_hops"] =
            [
                $"ALTER TABLE {DatabaseName}.flow_hops ADD INDEX IF NOT EXISTS idx_flow_emission_epoch emission_epoch TYPE minmax GRANULARITY 4;",
                $"ALTER TABLE {DatabaseName}.flow_hops ADD INDEX IF NOT EXISTS idx_flow_origin origin_address TYPE bloom_filter GRANULARITY 4;",
                $"ALTER TABLE {DatabaseName}.flow_hops ADD INDEX IF NOT EXISTS idx_flow_dest dest_address TYPE bloom_filter GRANULARITY 4;",
                $"ALTER TABLE {DatabaseName}.flow_hops ADD INDEX IF NOT EXISTS idx_flow_origin_type origin_type TYPE set(10) GRANULARITY 4;",
                $"ALTER TABLE {DatabaseName}.flow_hops ADD INDEX IF NOT EXISTS idx_flow_dest_type dest_type TYPE set(10) GRANULARITY 4;",
            ],
            ["flow_tracking_state"] =
            [
                $"ALTER TABLE {DatabaseName}.flow_tracking_state ADD INDEX IF NOT EXISTS idx_fts_pending (emission_epoch, is_complete) TYPE set(2) GRANULARITY 4;",
            ],
        };

    /// <summary>
    /// Generates one self-contained migration script per table, plus a prelude that drops MVs.
    /// Each table script: CREATE _new, INSERT SELECT, RENAME swap, ADD INDEXes, optional DROP _old (commented).
    /// Designed to be run sequentially with disk reclamation between tables.
    /// </summary>
    public static IReadOnlyList<(string FileName, string Content)> GenerateMigrationScriptsPerTable()
    {
        var files = new List<(string, string)>();
        var indexesByTable = GetSecondaryIndexesByTable();

        // 00: prelude — drop MVs (they reference the tables being migrated)
        var prelude = new System.Text.StringBuilder();
        prelude.AppendLine("-- =============================================================");
        prelude.AppendLine("-- 00 — Drop materialized views");
        prelude.AppendLine("-- Run this FIRST. MVs will be recreated by the indexer on next startup.");
        prelude.AppendLine("-- =============================================================");
        foreach (var mv in MaterializedViewsToDrop)
        {
            prelude.AppendLine($"DROP VIEW IF EXISTS {DatabaseName}.{mv};");
        }
        files.Add(("00_drop_mvs.sql", prelude.ToString()));

        // 01..NN: one script per table
        var tables = GetPartitionMigrations();
        for (int i = 0; i < tables.Count; i++)
        {
            var (tableName, createDdl) = tables[i];
            var sb = new System.Text.StringBuilder();
            sb.AppendLine("-- =============================================================");
            sb.AppendLine($"-- {(i + 1):D2} — Migrate {tableName}");
            sb.AppendLine("-- Steps: CREATE _new -> INSERT SELECT -> RENAME swap -> ADD INDEXes");
            sb.AppendLine("-- After verifying counts, uncomment the DROP at the bottom to free disk.");
            sb.AppendLine("-- =============================================================");
            sb.AppendLine();
            sb.AppendLine($"-- 1. Create the new partitioned table");
            sb.AppendLine($"{createDdl.TrimEnd()};");
            sb.AppendLine();
            sb.AppendLine($"-- 2. Copy data (this is the long step)");
            sb.AppendLine($"INSERT INTO {DatabaseName}.{tableName}_new SELECT * FROM {DatabaseName}.{tableName};");
            sb.AppendLine();
            sb.AppendLine($"-- 3. Atomic swap: original -> _old, _new -> active");
            sb.AppendLine($"RENAME TABLE {DatabaseName}.{tableName} TO {DatabaseName}.{tableName}_old, {DatabaseName}.{tableName}_new TO {DatabaseName}.{tableName};");
            sb.AppendLine();

            if (indexesByTable.TryGetValue(tableName, out var indexes) && indexes.Length > 0)
            {
                sb.AppendLine($"-- 4. Re-add secondary indexes");
                foreach (var idx in indexes)
                {
                    sb.AppendLine(idx);
                }
                sb.AppendLine();
            }

            sb.AppendLine($"-- 5. Verify counts match before dropping the old table:");
            sb.AppendLine($"--    SELECT count() FROM {DatabaseName}.{tableName};");
            sb.AppendLine($"--    SELECT count() FROM {DatabaseName}.{tableName}_old;");
            sb.AppendLine();
            sb.AppendLine($"-- 6. Once verified, uncomment to free disk space:");
            sb.AppendLine($"-- DROP TABLE IF EXISTS {DatabaseName}.{tableName}_old;");

            files.Add(($"{(i + 1):D2}_{tableName}.sql", sb.ToString()));
        }

        return files;
    }

    /// <summary>
    /// Generates the full migration SQL script for an existing database.
    /// This migrates tables to use PARTITION BY, codecs, and TTL.
    /// IMPORTANT: Run during a maintenance window - the INSERT SELECTs can take time on large tables.
    /// The materialized views that feed into transactions/logs must be recreated to target the new tables.
    /// </summary>
    public static string GenerateMigrationScript()
    {
        var sb = new System.Text.StringBuilder();
        sb.AppendLine("-- =============================================================");
        sb.AppendLine("-- Storage Optimization Migration Script");
        sb.AppendLine("-- Adds: PARTITION BY epoch, column codecs, TTL");
        sb.AppendLine("-- =============================================================");
        sb.AppendLine("-- IMPORTANT: Run during a maintenance window.");
        sb.AppendLine("-- Stop the indexer before running to avoid writes to old tables.");
        sb.AppendLine("-- The INSERT SELECTs may take time depending on data volume.");
        sb.AppendLine("-- =============================================================");
        sb.AppendLine();

        // Step 1: Drop materialized views that reference the tables being migrated
        sb.AppendLine("-- Step 1: Drop materialized views (they reference old tables)");
        foreach (var mv in MaterializedViewsToDrop)
        {
            sb.AppendLine($"DROP VIEW IF EXISTS {DatabaseName}.{mv};");
        }
        sb.AppendLine();

        // Step 2: Create new tables and migrate data
        sb.AppendLine("-- Step 2: Create new tables with partitioning + codecs, migrate data");
        foreach (var (tableName, createDdl) in GetPartitionMigrations())
        {
            sb.AppendLine($"-- Migrate: {tableName}");
            sb.AppendLine($"{createDdl.TrimEnd()};");
            sb.AppendLine($"INSERT INTO {DatabaseName}.{tableName}_new SELECT * FROM {DatabaseName}.{tableName};");
            sb.AppendLine();
        }

        // Step 3: Atomic rename
        sb.AppendLine("-- Step 3: Atomic rename (old -> _old, new -> active)");
        foreach (var (tableName, _) in GetPartitionMigrations())
        {
            sb.AppendLine($"RENAME TABLE {DatabaseName}.{tableName} TO {DatabaseName}.{tableName}_old, {DatabaseName}.{tableName}_new TO {DatabaseName}.{tableName};");
        }
        sb.AppendLine();

        // Step 4: Re-add indexes on renamed tables
        sb.AppendLine("-- Step 4: Re-add secondary indexes");
        sb.AppendLine($"ALTER TABLE {DatabaseName}.transactions ADD INDEX IF NOT EXISTS idx_from from_address TYPE bloom_filter GRANULARITY 4;");
        sb.AppendLine($"ALTER TABLE {DatabaseName}.transactions ADD INDEX IF NOT EXISTS idx_to to_address TYPE bloom_filter GRANULARITY 4;");
        sb.AppendLine($"ALTER TABLE {DatabaseName}.transactions ADD INDEX IF NOT EXISTS idx_hash hash TYPE bloom_filter GRANULARITY 4;");
        sb.AppendLine($"ALTER TABLE {DatabaseName}.logs ADD INDEX IF NOT EXISTS idx_source source_address TYPE bloom_filter GRANULARITY 4;");
        sb.AppendLine($"ALTER TABLE {DatabaseName}.logs ADD INDEX IF NOT EXISTS idx_dest dest_address TYPE bloom_filter GRANULARITY 4;");
        sb.AppendLine($"ALTER TABLE {DatabaseName}.logs ADD INDEX IF NOT EXISTS idx_type log_type TYPE set(20) GRANULARITY 4;");
        sb.AppendLine($"ALTER TABLE {DatabaseName}.logs ADD INDEX IF NOT EXISTS idx_tx_hash tx_hash TYPE bloom_filter GRANULARITY 4;");
        sb.AppendLine($"ALTER TABLE {DatabaseName}.balance_snapshots ADD INDEX IF NOT EXISTS idx_address address TYPE bloom_filter GRANULARITY 4;");
        sb.AppendLine($"ALTER TABLE {DatabaseName}.flow_hops ADD INDEX IF NOT EXISTS idx_flow_emission_epoch emission_epoch TYPE minmax GRANULARITY 4;");
        sb.AppendLine($"ALTER TABLE {DatabaseName}.flow_hops ADD INDEX IF NOT EXISTS idx_flow_origin origin_address TYPE bloom_filter GRANULARITY 4;");
        sb.AppendLine($"ALTER TABLE {DatabaseName}.flow_hops ADD INDEX IF NOT EXISTS idx_flow_dest dest_address TYPE bloom_filter GRANULARITY 4;");
        sb.AppendLine($"ALTER TABLE {DatabaseName}.flow_hops ADD INDEX IF NOT EXISTS idx_flow_origin_type origin_type TYPE set(10) GRANULARITY 4;");
        sb.AppendLine($"ALTER TABLE {DatabaseName}.flow_hops ADD INDEX IF NOT EXISTS idx_flow_dest_type dest_type TYPE set(10) GRANULARITY 4;");
        sb.AppendLine($"ALTER TABLE {DatabaseName}.flow_tracking_state ADD INDEX IF NOT EXISTS idx_fts_pending (emission_epoch, is_complete) TYPE set(2) GRANULARITY 4;");
        sb.AppendLine();

        // Step 5: Recreate materialized views (from GetSchemaStatements, they use CREATE ... IF NOT EXISTS)
        sb.AppendLine("-- Step 5: Recreate materialized views");
        sb.AppendLine("-- Run the application's schema initialization (GetSchemaStatements) to recreate MVs.");
        sb.AppendLine("-- Or restart the application - it will recreate them on startup.");
        sb.AppendLine();

        // Step 6: Verify and drop old tables
        sb.AppendLine("-- Step 6: After verifying everything works, drop old tables");
        foreach (var (tableName, _) in GetPartitionMigrations())
        {
            sb.AppendLine($"-- DROP TABLE IF EXISTS {DatabaseName}.{tableName}_old;");
        }
        sb.AppendLine();

        // Also add TTL to existing flow_tracking_state (if already migrated via rename)
        sb.AppendLine("-- TTL is applied via the new table definition above.");
        sb.AppendLine("-- For existing tables not migrated, apply TTL with:");
        sb.AppendLine($"-- ALTER TABLE {DatabaseName}.flow_tracking_state MODIFY TTL toDateTime(updated_at) + INTERVAL 90 DAY WHERE is_complete = 1;");

        return sb.ToString();
    }
}
