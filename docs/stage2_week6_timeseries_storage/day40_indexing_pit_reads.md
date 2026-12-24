# Day 40 - Indexing, Query Plans, and Point-in-Time and Latest-Tick Reads

## Project overview

This exercise adds bounded read patterns for the TimescaleDB RTM tables created in Days 37–39. The `TimescaleLmpReader` provides latest-tick queries for dashboards, point-in-time queries for audits and backtests, hourly rollup reads for reporting, and an explanation-plan helper for PostgreSQL performance checks.

The primary goal is to keep read paths time-bounded and reproducible while still resolving the most current accepted revision for each node.

## What we added to the code

The reader is constructed once with a parameterized SQL executor. It separates read access from the write-side bulk upserter and exposes typed latest-tick, point-in-time, hourly-rollup, and query-plan results.

The latest-tick method queries a zone and ISO for only the configured lookback window, using a default of thirty minutes. It filters by ISO, zone, and `timestamp_utc >= NOW() - lookback`, so TimescaleDB can prune chunks that fall outside the window. Inside that window, `DISTINCT ON (iso, node_id)` selects one row per node.

Rows are ordered by ISO, node, timestamp descending, and revision descending. This means the newest interval timestamp is selected first, and the highest revision wins if the same node and timestamp contain multiple stored revisions.

The point-in-time method accepts an ISO, node ID list, as-of UTC timestamp, and lookback window. It returns one row per node with an interval timestamp no later than the as-of value and no older than the lookback boundary. The as-of read therefore searches a bounded historical interval instead of scanning every future or older revision.

Its `DISTINCT ON` ordering uses timestamp first and revision second, making the newest interval at or before the as-of time the authoritative value in this implementation. A later revision for an older interval can only win when its timestamp is otherwise the latest selected timestamp.

The hourly rollup method reads `rtm_lmp_hourly_cagg`, using ISO and zone filters and a bounded hours-back window. It exposes bucket, node, zone, average, minimum, maximum, sample standard deviation, and tick count. This avoids raw five-minute reads for reporting queries that can accept hourly aggregates.

The query-plan helper uses `EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT)` on a latest-tick raw-table scan. It returns the PostgreSQL plan rows so operators or CI checks can inspect chunk pruning, index use, buffer reads, and execution time after index or compression changes.

## Practical note

The latest-tick and point-in-time methods depend on a sufficiently accurate UTC clock and a lookback window that matches the market's update cadence. A short window can miss a valid late tick, while an unnecessarily large window increases chunk and row work.

The Day 37 index on ISO, node ID, and descending UTC timestamp can support the zone-plus-node query pattern, but the zone filter and table data distribution determine whether that index is the preferred plan. Compression segmentation and actual row density should be tested with representative production-like data.

`DISTINCT ON` is deterministic for the supplied ordering. Revision ordering alone does not replace market status or settlement-final rules. The reader should not interpret revision 1 as final unless the upstream ISO contract explicitly defines that revision or status meaning.

The point-in-time query is as-of by interval timestamp and bounded lookback. It does not reconstruct every earlier revision or audit a sequence of corrections. A settlement audit that needs the exact revision visible at a historical wall-clock ingestion time would need an ingestion-history or correction timestamp column in the schema.

The `EXPLAIN (ANALYZE, BUFFERS)` helper executes the query and should not run against production write-lock-sensitive workloads without operational limits. Plan output should be compared under representative parameters, because one ISO and zone combination can look efficient while another has different chunk or compression behavior.

## Interview takeaway

I would require every time-series read to include an explicit lower and, where applicable, upper timestamp boundary. This gives TimescaleDB the information needed for chunk pruning and prevents accidental table-wide scans.

For latest-tick reads, I would use `DISTINCT ON` only with a complete and stable ordering. Timestamp and revision order should match the market identity and correction contract.

For point-in-time reads, I would define whether “as of” means the latest interval timestamp before the requested time or the revisions known at a historical wall-clock time. Those are different questions and should not be implemented as one assumption.

For verification, I would inspect `EXPLAIN (ANALYZE, BUFFERS)` output and monitor selected chunks, index usage, buffer hits and reads, and execution time. I would also choose hourly rollups for coarse analysis and raw bounded reads only for dashboards or audits that need interval-level values.
