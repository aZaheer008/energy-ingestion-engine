# Day 53 - Structured Telemetry, Event-Time Lag SLOs, and Trace Context

## Project overview

This exercise introduces a bounded-cardinality telemetry recorder for the ingestion, storage, WebSocket, and cross-runtime bridge pipeline. `GridTelemetryRecorder` creates trace context, records stage latency and outcome counts, tracks event-time lag, and evaluates SLO thresholds.

The goal is to correlate a batch across runtime hops and detect stale or unhealthy pipeline behavior even when HTTP health checks remain successful.

## What we added to the code

The recorder accepts a service name and SLO thresholds. The defaults allow up to two minutes of event-time lag, a 500 ms stage P95, and a two-percent quarantine ratio.

`createTraceContext()` creates a trace ID with a timestamp and random suffix, and stores the batch ID, source replica ID, and start time. The context is a correlation handle for callers to pass into downstream stages.

`recordStage()` receives a trace context, pipeline stage, outcome, duration, tick count, quarantined count, and event-time lag. The current implementation uses the context only as an input and does not automatically attach it to logs or outbound RPC metadata.

Stage metrics are grouped by a bounded key made from stage and outcome. This keeps labels to a small fixed set instead of adding node IDs or timestamps as metric labels.

The recorder retains up to 1,024 duration samples per stage/outcome key. Older samples shift out, keeping long-running daemon memory bounded. It calculates P50 and P95 from the retained sample window.

The ingest-flush stage contributes tick count to the observed total. Quarantined counts contribute to the global quarantine total. The maximum observed event-time lag is updated when a new lag is higher.

The SLO evaluator checks maximum event lag, quarantine ratio, and stage P95. A stage P95 breach is reported with the bounded stage/outcome key. The snapshot includes service name, totals, maximum lag, SLO health, and per-stage count/error/quarantine/P50/P95 summaries.

The standalone demo creates a trace context, records flush, TimescaleDB upsert, and bridge quarantine stages, and prints the telemetry snapshot.

## Practical note

The trace context is not automatically propagated by this recorder. A real integration must add `traceId`, `batchId`, and `sourceReplicaId` to structured logs, gRPC metadata, HTTP headers, WebSocket control frames, or a tracing SDK. Otherwise, the context exists only in the calling process.

The SLO evaluator uses process-lifetime counters and a rolling duration sample window. A long-running process can have a quarantine ratio influenced by old traffic, while P95 reflects only the latest 1,024 samples. Production alerting may need time-windowed counters and histogram buckets.

Event-time lag is supplied by callers. The recorder does not derive it from the tick timestamp. A pipeline stage must calculate `nowMs - eventTimestampUtc` and pass the result consistently.

The quarantine ratio is global across all observed ingest-flush ticks. It does not separate ISO, zone, or market type. That is intentional for bounded cardinality, but it can hide a severe problem in one small zone.

The trace ID generator uses a timestamp and random suffix. It is suitable for a demo but does not provide distributed trace parent/child semantics. OpenTelemetry or W3C trace context would be more appropriate for cross-runtime propagation.

## Interview takeaway

I would correlate a batch with a trace ID, batch ID, source replica ID, and start time, then pass those fields through every runtime hop. A trace ID helps incident review, while batch and replica IDs help deduplicate and locate the exact source.

I would monitor event-time lag separately from transport health. A healthy HTTP response does not prove that a five-minute RTM interval is current.

I would keep metric labels bounded. Stage and outcome are useful fixed dimensions, while node ID, timestamp, and tick key should remain log or trace attributes rather than metric labels.

For production, I would add OpenTelemetry propagation, histogram-based P95 metrics, time-windowed SLO counters, alert routing, and per-ISO/zone dashboards with controlled cardinality. I would also validate clock synchronization and define lag thresholds per market interval.
