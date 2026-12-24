-- ============================================================================
-- Day 38: Continuous Aggregates, Retention Policies, & Rollup Refresh
-- Execution Order: 1 (Create CAGG) -> 2 (Refresh Policy) ->
--                  3 (Retention Policy) -> 4 (Verify Query)
-- Prerequisites: Day 37 script (rtm_lmp_ticks hypertable) must already exist.
-- ============================================================================

-- [1] Runs once during Week 6 migration deployment (after Day 37).
-- Why: Pre-computes hourly nodal LMP rollups (mean, min, max, volatility, tick
--      count) incrementally so dashboards and risk APIs avoid raw table scans.
CREATE MATERIALIZED VIEW IF NOT EXISTS rtm_lmp_hourly_cagg
WITH (timescaledb.continuous) AS
SELECT
    time_bucket(INTERVAL '1 hour', timestamp_utc) AS bucket_utc,
    iso,
    node_id,
    zone,
    AVG(lmp)                                     AS avg_lmp,
    MIN(lmp)                                     AS min_lmp,
    MAX(lmp)                                     AS max_lmp,
    STDDEV_SAMP(lmp)                             AS stddev_lmp,
    COUNT(*)                                     AS tick_count
FROM rtm_lmp_ticks
GROUP BY
    bucket_utc,
    iso,
    node_id,
    zone
WITH NO DATA;

-- [2] Runs once to schedule incremental background refreshes.
-- Why: Keeps recent buckets current while leaving a 2-hour lag window so late
--      5-minute RTM ticks and revisions settle before finalization.
SELECT add_continuous_aggregate_policy(
    'rtm_lmp_hourly_cagg',
    start_offset      => INTERVAL '3 days',
    end_offset        => INTERVAL '2 hours',
    schedule_interval => INTERVAL '15 minutes',
    if_not_exists     => TRUE
);

-- [3] Runs once to enforce hot-tier storage boundaries on raw 5-minute ticks.
-- Why: Automatically drops raw chunks older than 90 days (after Parquet/archive
--      export) to prevent unbounded SSD growth and vacuum overhead.
SELECT add_retention_policy(
    'rtm_lmp_ticks',
    drop_after    => INTERVAL '90 days',
    if_not_exists => TRUE
);

-- [4] Runs on-demand by ops/QA or API read layer after migrations.
-- Why: Confirms fast, index-backed retrieval of recent hub volatility without
--      touching raw 5-minute rows.
SELECT
    bucket_utc,
    iso,
    node_id,
    zone,
    avg_lmp,
    min_lmp,
    max_lmp,
    stddev_lmp
FROM rtm_lmp_hourly_cagg
WHERE zone = 'HB_HOUSTON'
  AND bucket_utc >= NOW() - INTERVAL '24 hours'
ORDER BY bucket_utc DESC, node_id;
