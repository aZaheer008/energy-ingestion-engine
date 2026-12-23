# Day 35 - Telemetry Observability, Watermarks, and Dead-Letter Replay Queues

## Project overview

This exercise completes the pre-project RTM ingestion exercises with three operational safeguards: event-time lag measurement, bounded dead-letter quarantine, and controlled replay. Together, they help engineers detect stale streams, isolate records that cannot be processed, and recover those records without blocking normal ingestion.

The project shifts the operator's view from whether the HTTP transport is reachable to whether the telemetry pipeline is actually processing current market data.

## What we added to the code

`RtmObservabilityTracker` records accepted ingests and duplicate suppressions. For each ingested timestamp, it compares the event time with the current wall-clock time and tracks the largest observed lag. This can reveal stale RTM or ISO feeds even if health checks continue returning successful HTTP responses.

The tracker also exposes an immutable point-in-time health snapshot containing the capture time, maximum event lag, ingested and duplicate counts, DLQ depth, and overflow-drop count. In a real service, this snapshot could feed a metrics exporter or `/health` endpoint.

`BoundedDeadLetterQueue` provides a fixed upper limit for quarantined payloads. Records that fail schema validation, exhaust retries, or encounter an open circuit breaker can be added to the queue instead of blocking the ring buffer or hot ingestion path.

When the DLQ reaches its capacity, the oldest entry is removed and `droppedOverflow` increases. This preserves a hard memory ceiling but does not silently imply that lost quarantine entries are durable; the counter explicitly records that data was evicted.

The `replay()` method removes a bounded batch from the queue and calls a handler for each entry. Successful records are removed from quarantine. Entries that fail or throw are re-quarantined with an incremented attempt count. This gives the recovery process bounded work and allows operators to stop or repeat replay without flooding a downstream sink.

The demo creates health metrics, records a 12-second event lag and duplicate, quarantines an invalid LMP record, and attempts replay of that record.

## Practical note

An in-memory DLQ is operationally useful but is not a durable delivery system. Its entries disappear when the process restarts, and DLQ state is not shared across service instances. Production deployments should persist unresolved entries in PostgreSQL, Kafka, object storage, or a dedicated queue and include retention and replay controls.

Event-lag metrics depend on a valid and reasonably synchronized UTC clock. Network clock differences, corrected historical intervals, and delayed legitimate settlements can affect interpretation. Lag should therefore be measured with source timestamps and reviewed alongside freshness thresholds and ISO schedule behavior.

The DLQ replay handler determines success by a boolean result. A production implementation should separate permanent schema failures from transient downstream failures, enforce replay limits, use exponential backoff or circuit breaking, and avoid replaying unbounded batches.

The current replay removes entries before processing them and re-quarantines failures. If the process crashes during a batch, records in that batch may be lost from the in-memory queue. A persisted DLQ or a pending/retrying state would be required for crash-safe recovery.

## Interview takeaway

I would combine transport, pipeline, event-time, and quarantine metrics instead of relying on process health alone. Event lag can expose stale upstream telemetry while transport checks remain green.

I would isolate poison records in a bounded DLQ so they do not block valid data. Replay would be explicit, bounded, idempotent, and attempt-aware. I would retain overflow and replay-failure metrics so operators can distinguish a healthy duplicate from a lost or unresolved record.

For production, I would add persistence, shared instance state, alert thresholds, replay authorization, clock synchronization checks, and durable audit records. The in-memory design is a useful exercise, but it should not be described as a production-complete lossless recovery mechanism.
