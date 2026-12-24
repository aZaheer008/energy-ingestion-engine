# Day 41 - Tiered Storage Export and Storage Benchmarking

## Project overview

This exercise prepares TimescaleDB hot data for a hot/cold storage lifecycle. The `TimescaleStorageBenchmark` measures chunked upsert latency and throughput, calculates tail percentiles, and creates a chunk export manifest that can be verified before the retention policy removes old raw data.

The objective is to improve capacity planning and prevent a retention job from deleting raw RTM observations before a cold-tier copy is known to contain the expected rows.

## What we added to the code

The benchmark binds a `TimescaleLmpUpserter` and optionally an export sink. The upserter performs the staged database writes, while the exporter writes a Parquet chunk and reports how many rows it accepted.

`runWriteBenchmark()` slices a normalized tick batch into the requested chunk size and times every upsert call with `performance.now()`. It reports total ticks, elapsed milliseconds, ticks per second, and P50, P95, and P99 chunk latency. The percentile helper uses sorted measured latencies and a nearest-rank-style position.

The benchmark rejects a zero or negative chunk size. This prevents an invalid loop increment and a zero-duration or otherwise misleading benchmark result.

After the write loop, `exportAndVerifyChunk()` builds an archival manifest for the exported time range. It calculates the minimum and maximum LMP and the earliest and latest UTC timestamps, then creates an artifact path using the ISO and the earliest date.

The export sink is optional. Without an exporter, the manifest is marked verified. When an exporter is supplied, the result is verified only if it reports the same written row count as the source batch. The verification is a row-count check, not a content hash or independent read-back audit.

The standalone demo generates 250 synthetic ERCOT ticks with positive and negative LMP values. It uses the real upserter with a mock SQL executor and a mock Parquet sink, then prints the benchmark report and export manifest.

## Practical note

The benchmark times upserter calls, including their transaction and database work when backed by a real executor. It does not include network requests from a separate process or the later export step in elapsed write throughput unless the design is extended to measure that separately.

Tail percentile values depend on the selected benchmark size and environment. The nearest-rank-style calculation is suitable for a compact learning harness, but a capacity sign-off should also record repeated runs, hardware, database pool settings, connection warm-up, chunk count, and data distribution.

A cold export should be more than a row-count copy for archival use. Production verification should read the artifact back, confirm timestamp and market identity uniqueness, validate LMP bounds and null handling, and compare checksums or exact aggregate and row counts before retention deletes source chunks.

The exported empty-slice manifest is marked verified without invoking the sink. That behavior is useful for a no-work case, but it should not be interpreted as evidence that a historical chunk was archived.

The retention policy in Day 38 remains independent. Raw TimescaleDB chunks older than ninety days should not be dropped until the archive destination, verification status, retention ownership, and recovery process are confirmed.

## Interview takeaway

I would separate write performance measurement from export verification. Write benchmarks would record total throughput and tail chunk latency, while archival code would produce and verify a manifest against the cold-tier artifact.

I would treat P95 and P99 values as signals for tail behavior rather than judging a system by an average alone. The benchmark should run repeatedly on representative staged data, not rely on a single synthetic result.

I would gate retention with verification evidence. An artifact path and matching row count are useful initial signals, but a production archive should support read-back, checksums or hashes, source and destination reconciliation, and explicit failure handling before the TimescaleDB retention job is allowed to drop a chunk.
