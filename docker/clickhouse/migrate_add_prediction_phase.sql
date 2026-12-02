-- EP≥241 Prediction phase (qubic/core v1.314) — ingestion schema.
--
-- Core emits three `LOG_CUSTOM_MESSAGES` events once the epoch has switched to the
-- prediction ranking:
--
--   PRED_SWI  — fired at the switch tick.  Carries { computorsQualified, firstHour }.
--   PRED_ANS  — fired on every hour-close tick, one per identity that takes part.
--               Carries { publicKey, hour, solutionTick, solutionIndexInTick, answer }.
--               answer: 0 = down, 1 = up, 2 = none.
--   PRED_RES  — fired on every stored price tick.  Carries { hour, target }.
--               target: 0 = down, 1 = up, 2 = no price (the hour counts for nobody).
--
-- These tables hold the raw events.  An accuracy leaderboard is a MV rollup over
-- PRED_ANS + PRED_RES joined on hour: per-identity (hours, correct, accuracy).
-- Kept as a persisted rollup per the project's ClickHouse-perf rule — never
-- FINAL/full-table on the request path.
--
-- Idempotent — safe to run on an existing cluster; each statement uses IF NOT EXISTS.

-- Switch events — at most one row per (epoch, switch_tick).
CREATE TABLE IF NOT EXISTS qubic.prediction_switch (
    epoch UInt32,
    switch_tick UInt64,
    first_hour UInt32,
    computors_qualified UInt32,
    timestamp DateTime64(3),
    created_at DateTime64(3) DEFAULT now64(3)
) ENGINE = ReplacingMergeTree(created_at)
ORDER BY (epoch, switch_tick);

-- One row per (identity, hour) once the hour has closed.  `answer` is what the
-- identity's network answered; if the hour's price never stores (target=2) the
-- row still lands but doesn't contribute to accuracy.
CREATE TABLE IF NOT EXISTS qubic.prediction_answers (
    epoch UInt32,
    hour UInt32,
    public_key String,
    answer UInt8,                            -- 0 = down, 1 = up, 2 = none
    solution_tick UInt64,
    solution_index_in_tick UInt32,
    close_tick UInt64,                       -- tick that logged PRED_ANS for this hour
    timestamp DateTime64(3),
    created_at DateTime64(3) DEFAULT now64(3)
) ENGINE = ReplacingMergeTree(created_at)
ORDER BY (epoch, hour, public_key);

ALTER TABLE qubic.prediction_answers ADD INDEX IF NOT EXISTS idx_pa_pk public_key TYPE bloom_filter GRANULARITY 4;

-- One row per hour once its price stores (PRED_RES).  `target` 2 means the hour
-- counts for nobody; both prediction_answers rows and the MV rollup filter these
-- out.
CREATE TABLE IF NOT EXISTS qubic.prediction_results (
    epoch UInt32,
    hour UInt32,
    target UInt8,                            -- 0 = down, 1 = up, 2 = no price (skip)
    store_tick UInt64,
    timestamp DateTime64(3),
    created_at DateTime64(3) DEFAULT now64(3)
) ENGINE = ReplacingMergeTree(created_at)
ORDER BY (epoch, hour);

-- Per-identity accuracy rollup: hours counted, correct answers, accuracy.
--
-- Snapshot pattern — written by the nightly rollup job (same cadence as the rest
-- of the explorer's analytics rollups).  Request path reads this table FINAL-free
-- per the atlas_clickhouse_perf rule; the rollup job is the only writer so the
-- snapshot is self-consistent per (epoch, public_key).
CREATE TABLE IF NOT EXISTS qubic.prediction_accuracy (
    epoch UInt32,
    public_key String,
    hours UInt32,                            -- counted hours (denominator)
    correct UInt32,                          -- correct answers (numerator)
    accuracy Float64,                        -- correct / hours, precomputed
    ranked_by_accuracy UInt8,                -- 1 iff correct >= BPP9000_PREDICTION_MIN_CORRECT (12)
    first_counted_hour UInt32,
    last_counted_hour UInt32,
    updated_at DateTime64(3) DEFAULT now64(3)
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (epoch, public_key);

-- Secondary — "top identities in epoch X" leaderboard query hits this.
ALTER TABLE qubic.prediction_accuracy ADD INDEX IF NOT EXISTS idx_pa_epoch_acc (epoch, accuracy) TYPE minmax GRANULARITY 4;
