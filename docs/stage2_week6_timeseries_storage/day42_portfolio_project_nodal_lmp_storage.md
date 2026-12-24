# Day 42 - Portfolio Project 6: The Nodal LMP Storage Subsystem

## Project overview

This portfolio project combines the Week 6 TimescaleDB and TypeScript work into one storage boundary for the real-time ISO ingestion daemon. `NodalLmpStorageSubsystem` provides the write, read, query-plan, benchmark, and cold-export collaborators used by the ingestion and analytics layers.

The result demonstrates how nodal RTM ticks move from normalized daemon output into a time-series database, are read through bounded patterns, and are prepared for archival and retention workflows.

## What we added to the code

The subsystem creates a `TimescaleLmpUpserter`, `TimescaleLmpReader`, and `TimescaleStorageBenchmark` around the supplied SQL executor. Its default configuration uses 1,000-tick upsert chunks and an S3-style archive prefix.

The `persistDaemonBatch()` method is intended to act as the ingestion daemon's sink writer. It sends normalized ticks through chunked, parameterized bulk upserts and accumulates the number of ticks reported by the upserter. The local counter helps expose cumulative subsystem volume in metrics.

The read methods expose latest-tick lookup, point-in-time lookup, and hourly continuous-aggregate reads. These delegate to the bounded reader and keep zone, ISO, node, and timestamp constraints outside the API route implementation.

The subsystem also exposes `verifyQueryPlan()` for staging or CI query-plan checks and `runBenchmarkAndExport()` for write-tail benchmarking and cold-tier export verification. A benchmark result is accepted only when the export manifest is marked verified.

The standalone demo uses a mock SQL executor and mock Parquet sink. It demonstrates daemon-batch persistence, chunk-plan output, benchmark reporting, export verification, and subsystem metrics without requiring a live TimescaleDB instance.

## Practical note

The subsystem is a composition layer, not a complete production storage platform. It does not create or migrate the TimescaleDB schema, authenticate a live database, manage durable retries, or persist cold-export audit records. SQL migrations and policies remain separate Week 6 infrastructure.

The upserter handles exact replay identity using ISO, node ID, UTC timestamp, and revision. It does not currently add a separate numeric revision guard or settlement-status rule. Revision ordering and final/current settlement semantics must be defined in the market contract and implemented explicitly before it is described as revision-safe against stale revisions.

The reader provides bounded latest-tick and point-in-time queries. It should not be treated as a historical ingestion audit unless the schema also stores wall-clock ingestion or correction history.

The export verification in this implementation compares exported row count with the source batch count. It is not a checksum, read-back, or archive consistency verification. Production retention should require stronger reconciliation and durable verification evidence.

## Interview takeaway

I would present the subsystem as a coordinator over independent database responsibilities. The upserter owns chunked writes and conflict handling, the reader owns bounded query patterns, the benchmark owns write/export measurement, and the ISO daemon owns ingestion and downstream flushing.

The system reduces duplication and gives routes and scheduled jobs one storage interface. It also keeps time-series storage concerns separate from HTTP polling and webhook parsing.

For production, I would add migrations and connection pooling, durable retries and partial-batch recovery, explicit revision and settlement status rules, shared replay ledgers, stronger export read-back and checksums, metrics and alerts, and database integration tests. TimescaleDB compression, continuous aggregates, retention, and cold export should remain scheduled, observable policies rather than hidden behavior.
