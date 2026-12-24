# Day 38 - Continuous Aggregates, Retention Policies, and Rollup Refresh

## Project overview

This exercise builds on the `rtm_lmp_ticks` TimescaleDB hypertable from Day 37. It creates an hourly continuous aggregate for faster nodal and zonal analytics, schedules incremental rollup refreshes, and defines retention for raw five-minute ticks.

The result separates hot, frequently changing RTM data from precomputed hourly summaries that can serve dashboards and risk queries without repeatedly scanning every raw tick.

## What we added to the code

The migration creates `rtm_lmp_hourly_cagg` as a TimescaleDB continuous aggregate. It uses one-hour time buckets and groups by UTC bucket, ISO, node ID, and zone. For each group, it stores average LMP, minimum LMP, maximum LMP, sample standard deviation, and tick count.

The view is initially created without data, which requires a subsequent policy or explicit refresh process to populate historical buckets. This allows schema setup to complete without forcing a potentially expensive initial calculation during migration.

The aggregate refresh policy starts with a three-day lookback and excludes the latest two-hour window. It runs every fifteen minutes. The lookback handles incremental updates across recent hours, while the two-hour end offset leaves an unfinalized boundary for late five-minute ticks and revisions.

The refresh job does not promise that the latest two hours are immediately complete or current. It intentionally waits because a RTM revision or late tick can arrive after the first interval-level observation.

A separate retention policy drops raw `rtm_lmp_ticks` chunks older than ninety days. This policy is independent of the continuous aggregate policy and must only be enabled after the required archive, export, or downstream analytics copies are verified.

The verification query reads Houston-zone hourly rows from the aggregate for the latest twenty-four hours, ordered by bucket and node. It demonstrates that API or analysis reads can target the rollup rather than the raw five-minute table.

## Practical note

Continuous aggregates reduce repeated rollup work, but they require a refresh strategy and do not make raw data indefinitely durable. The start offset, end offset, and schedule interval should match market revision timing and reporting requirements.

The standard-deviation calculation is based on sample standard deviation over ticks currently included in each hourly bucket. Raw revisions, missing intervals, and late updates can change the result until the refresh window finalizes. It should not be presented as a validated volatility forecast.

The SQL assumes that a Day 37 Parquet, warehouse, or other downstream archive process already exists before the raw retention policy is enabled. Without a verified archive or a business requirement to remove raw data, ninety-day retention can cause irreversible loss.

The continuous aggregate also depends on the data model remaining stable. Changing source columns or revision identity rules may require backfill or reprocessing. The demo should not execute the retention policy before confirming the destination of old data.

## Interview takeaway

I would use continuous aggregates for repeated hourly, daily, or nodal calculations that should not rescan the raw table. The query should group by time and stable market dimensions, and the refresh policy should match late-arrival behavior rather than refresh every bucket on every schedule run.

I would keep a safety lag at the aggregate edge by setting an end offset. For this exercise, the two-hour lag gives revisions time to arrive before a bucket is considered stable. I would use the start offset to control how much historical range the refresh job revisits.

Retention should be separate from aggregation. I would only drop raw chunks after confirming export, replication, or archive coverage and after validating that downstream reports require only the rollup or older stored analytics. Monitoring refresh age, aggregate completeness, raw chunk age, and storage use would guide final policy thresholds.
