-- ============================================================================
-- Day 37: Hypertables, Time/Space Chunking, & Compression Policies
-- Execution Order: 1 (Extension) -> 2 (Table) -> 3 (Hypertable) ->
--                  4 (Index) -> 5 (Compression Config) -> 6 (Policy)
-- ============================================================================

-- [1] Runs once during DB bootstrap / migration initialization.
-- Why: Enables TimescaleDB hypertable and columnar compression primitives.
CREATE EXTENSION IF NOT EXISTS timescaledb;

-- [2] Runs during schema creation (before ingesting any Day 36 daemon batches).
-- Why: Stores canonical UTC timestamps, signed LMPs (negative prices allowed),
--      and revision tags in one ledger contract.
CREATE TABLE IF NOT EXISTS rtm_lmp_ticks (
    timestamp_utc   TIMESTAMPTZ      NOT NULL,
    iso             TEXT             NOT NULL,
    node_id         TEXT             NOT NULL,
    zone            TEXT             NOT NULL,
    revision        INTEGER          NOT NULL DEFAULT 0,
    lmp             DOUBLE PRECISION NOT NULL,
    ingested_at_utc TIMESTAMPTZ      NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_rtm_lmp_identity UNIQUE (iso, node_id, timestamp_utc, revision)
);

-- [3] Runs once after table creation (or migration up).
-- Why: Converts the table into a hypertable with 1-day chunks so partition
--      pruning stays fast and retention/compression jobs operate per chunk.
SELECT create_hypertable(
    'rtm_lmp_ticks',
    by_range('timestamp_utc', INTERVAL '1 day'),
    if_not_exists => TRUE
);

-- [4] Runs after hypertable creation (before heavy analytics/backfill queries).
-- Why: Accelerates latest-tick lookups and node-scoped volatility slices.
CREATE INDEX IF NOT EXISTS ix_rtm_lmp_node_time
    ON rtm_lmp_ticks (iso, node_id, timestamp_utc DESC);

-- [5] Runs during migration setup before enabling automated compression.
-- Why: Segments compressed columnar blocks by node/ISO so queries for one hub
--      do not decompress unrelated nodes, and orders rows for fast range scans.
ALTER TABLE rtm_lmp_ticks SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'iso, node_id, zone',
    timescaledb.compress_orderby   = 'timestamp_utc DESC'
);

-- [6] Runs once to register the TimescaleDB background worker job.
-- Why: Automatically compresses chunks older than 7 days (after typical RTM
--      revisions stabilize) without manual cron scripts or write locks.
SELECT add_compression_policy(
    'rtm_lmp_ticks',
    compress_after => INTERVAL '7 days',
    if_not_exists  => TRUE
);
