-- =============================================================================
-- Guarded selector for the ONE-TIME epoch_meta stats backfill.
--
-- Context: the old boundary-only upsert in EpochMetaSyncService re-inserted
-- epoch_meta rows with stats defaulted to 0; epoch_meta is a
-- ReplacingMergeTree(updated_at), so those zeroed rows won and wiped tx_count
-- etc. The repair recomputes stats from the insert-fed MV `epoch_tx_stats`
-- (pruning-proof — it keeps original counts even after raw transactions are
-- pruned). See POST /api/epoch/{epoch}/recompute-stats.
--
-- THE GUARD: `epoch_tx_stats` is a SummingMergeTree, so if the indexer ever
-- replayed an epoch its rows are summed twice (epoch 235 shows a clean 2x:
-- meta=9.7M vs MV=19.4M). Blindly restoring MV values would write those
-- inflated numbers. We have no per-tx cross-check for pruned epochs, so we
-- guard with a PRUNING-PROOF plausibility band: the transactions-per-tick rate
-- learned from epochs we know are trustworthy. A zeroed epoch whose MV-implied
-- rate exceeds that band is flagged SUSPECT and left for manual review instead
-- of being auto-restored with a likely-doubled count.
--
-- Written with subquery-derived tables (not WITH/CTEs): ClickHouse 24.1's
-- default analyzer mishandles CTE column references across joins.
--
-- Run:  docker compose exec -T clickhouse clickhouse-client --database qubic \
--         --multiquery < docker/clickhouse/backfill_epoch_stats_guarded.sql
-- Output: one row per zeroed epoch; column 6 `verdict` is APPLY | SUSPECT, with
--         the reason in `note`. Feed APPLY epochs to the recompute endpoint.
-- =============================================================================

SELECT
    z.epoch                                        AS epoch,
    z.mv_tx                                        AS mv_tx,
    z.ticks                                        AS ticks,
    round(z.tpt, 3)                                AS tx_per_tick,
    round(b.tpt_ceiling, 3)                        AS rate_ceiling,
    -- Single-token verdict (column 6, machine-readable); reason in `note`.
    if(z.ticks > 0 AND z.tpt <= b.tpt_ceiling, 'APPLY', 'SUSPECT') AS verdict,
    multiIf(
        z.ticks = 0,                 'no tick data',
        z.tpt > b.tpt_ceiling,       'rate over band - possible MV double-count',
                                     'ok'
    )                                              AS note
FROM
(
    -- Epochs the clobber zeroed, that the MV can still repair.
    SELECT
        em.epoch                          AS epoch,
        ets.mv                            AS mv_tx,
        t.tick_count                      AS ticks,
        ets.mv / nullIf(t.tick_count, 0)  AS tpt
    FROM (SELECT epoch FROM epoch_meta FINAL WHERE tx_count = 0) em
    INNER JOIN (
        SELECT epoch, sum(tx_count) AS mv FROM epoch_tx_stats FINAL GROUP BY epoch
    ) ets ON em.epoch = ets.epoch
    LEFT JOIN (
        SELECT epoch, uniqExact(tick_number) AS tick_count FROM ticks GROUP BY epoch
    ) t ON em.epoch = t.epoch
    WHERE ets.mv > 0
) z
CROSS JOIN
(
    -- Ceiling = 1.6x the worst TRUSTED tx/tick rate. Trusted = epoch_meta already
    -- populated AND equal to the MV sum (no clobber, no replay doubling). A real
    -- 2x replay (like 235) trips the ceiling; normal variation stays under it.
    SELECT max(tpt) * 1.6 AS tpt_ceiling
    FROM
    (
        SELECT em.tx_count / nullIf(t.tick_count, 0) AS tpt
        FROM (SELECT epoch, tx_count FROM epoch_meta FINAL WHERE tx_count > 0) em
        INNER JOIN (
            SELECT epoch, sum(tx_count) AS mv FROM epoch_tx_stats FINAL GROUP BY epoch
        ) ets ON em.epoch = ets.epoch AND em.tx_count = ets.mv
        INNER JOIN (
            SELECT epoch, uniqExact(tick_number) AS tick_count FROM ticks GROUP BY epoch
        ) t ON em.epoch = t.epoch
        WHERE t.tick_count > 0
    )
) b
ORDER BY z.epoch;
