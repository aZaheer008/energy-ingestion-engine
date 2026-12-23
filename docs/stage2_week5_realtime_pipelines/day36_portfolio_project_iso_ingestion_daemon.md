# Day 36 - Portfolio Project 5: The Real-Time ISO Ingestion Daemon

## Project overview

This portfolio project brings the Stage 2 RTM exercises together into one TypeScript ingestion coordinator. The `IsoIngestionDaemon` combines polling, upstream circuit protection, NDJSON streaming, normalization, deduplication, ring-buffer staging, downstream flushing, observability, and dead-letter recovery.

The result is a bounded local pipeline for ERCOT, PJM, or MISO style five-minute Real-Time Market telemetry. It is designed as a learning composition rather than a complete live ISO integration.

## What we added to the code

The daemon constructs the common resilience components once when it starts. It creates a circuit breaker, a fixed-capacity ring buffer, a deduplication and normalization pipeline, an in-memory DLQ, an observability tracker, and a streaming webhook processor.

The polling path calls the upstream RTM poller through the circuit breaker. A successful response is normalized and ring-buffered one tick at a time. Accepted ticks update event-lag and ingestion metrics, duplicate ticks update duplicate metrics, and invalid or rejected records are sent to the DLQ.

The webhook path accepts a readable NDJSON stream. The streaming processor parses complete records incrementally, batches valid ticks, and applies high/low watermark backpressure while downstream writes are pending. Each parsed tick is converted to the daemon's raw ISO format and passed through the same canonical ingestion path used by polling.

After polling or stream processing, the daemon drains the ring in controlled batches and calls the configured sink writer. If downstream storage rejects a batch, each tick is quarantined in the DLQ with retry-exhausted classification. The ring is drained before the downstream promise completes, so this implementation should be paired with a durable or replayable sink before use as a lossless pipeline.

The observability status returns the circuit-breaker state, flushed count, event lag, duplicate count, DLQ depth, and overflow count. The same observability components support bounded DLQ replay after the downstream service or circuit breaker recovers.

The standalone demo creates a mock daemon, processes an NDJSON stream containing valid and invalid records, flushes accepted ticks to a console sink, and prints stream and health metrics.

## Practical note

The current upstream poller is simulated. It does not contact a live ERCOT, PJM, or MISO endpoint. The sink writer is also injected, so the demo does not persist RTM ticks to PostgreSQL or another durable system.

The portfolio composition has important production gaps. It uses process-local circuit-breaker state, deduplication state, ring capacity, and DLQ storage. There is no shared coordinator for multi-instance deployments, no durable journal for successful or failed downstream writes, and no implemented token-bucket rate limiter. Invalid and full-buffer outcomes are both described by broad daemon quarantine logic rather than separate retry or backpressure policies.

The ring currently defaults to `DROP_OLDEST`, which preserves a recent rolling view but may permanently remove staged ticks. The downstream batch write and ring drain are therefore not crash-safe or lossless. Production use should persist writes first or retain them in a durable queue until downstream acknowledgement succeeds.

## Interview takeaway

I would present this portfolio project as a composition of resilience patterns rather than a claim of production readiness. Polling and webhooks enter a shared canonical ingestion boundary. The normalizer validates and deduplicates records, the ring stages bounded batches, the sink path handles downstream persistence, and the DLQ/observability components expose failures and stale feeds.

The individual components provide important protections: retries recover temporary upstream failures, the circuit breaker fails fast during sustained outages, streaming applies downstream backpressure, deduplication suppresses replay, and DLQ replay provides controlled recovery.

For a real trading system, I would add live ISO authentication and endpoints, durable storage and replay, distributed deduplication and breaker coordination, finite-value validation, token-bucket rate limiting, metrics with alerts, graceful shutdown, and end-to-end delivery acknowledgements.
