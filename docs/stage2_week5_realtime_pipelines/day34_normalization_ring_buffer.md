# Day 34 - Normalization, Deduplication, and Memory Ring Buffering

## Project overview

This exercise establishes a pre-storage staging boundary for real-time ISO telemetry. Raw ERCOT, PJM, or MISO ticks can arrive with inconsistent field types and can contain replayed or revisioned records. The pipeline converts each valid tick into a canonical form, rejects exact replays within a TTL window, and stages accepted ticks in a fixed-size memory ring.

The design protects downstream storage from malformed records and repeated ticks while keeping only a bounded amount of recent telemetry in memory.

## What we added to the code

The `TelemetryNormalizerPipeline` accepts raw ISO ticks and normalizes ISO identity, node ID, zone, UTC timestamp, signed LMP, and revision number. It converts the timestamp into an ISO UTC string and the LMP into a number. Negative LMP values remain valid because the implementation checks for `NaN` rather than requiring a positive price.

The pipeline creates a revision-aware deduplication key from the ISO, node ID, UTC timestamp, and revision. This prevents replayed versions of the same record from being accepted within the configured TTL while still allowing a newer revision to represent a separate market update.

Each accepted key is recorded with the ingestion time. Before processing a new tick, the pipeline lazily removes keys whose last accepted time is outside the TTL window. This avoids a separate timer thread and keeps stale entries from growing indefinitely, although deduplication memory is only cleaned when `ingest()` continues to receive ticks.

Accepted ticks are passed to `TelemetryRingBuffer`, which pre-allocates a fixed array of slots. The ring has two overflow policies: `DROP_OLDEST` overwrites and evicts the oldest tick, while `REJECT_NEWEST` leaves the ring unchanged and rejects the new tick.

The ring tracks `head`, `tail`, and `count`. `head` identifies the next write slot, `tail` identifies the next read slot, and `count` identifies occupied slots. Both write and read indexes wrap with modulo capacity, which makes the fixed array behave as a circular buffer.

The pipeline also provides `drainBuffer()` to remove ticks for downstream processing. A caller can drain the entire ring or request a maximum number of ticks. The demo compiles and runs as an ESM module and demonstrates a replay, a negative LMP, and oldest-slot eviction.

## Practical note

This implementation is a bounded in-memory staging layer, not a durable queue or persistent database. A process restart clears both the ring and deduplication map. In a multi-instance deployment, replay state is also local to each process unless the TTL ledger is shared externally.

The ring enforces capacity only after validation and deduplication. With `REJECT_NEWEST`, the rejected result includes the normalized tick so the caller can decide whether to retry or apply a different policy.

The TTL cleanup is lazy rather than scheduled. A period with no new ingests may leave stale entries physically present in the map until the next call. The ring itself remains fixed regardless of ingestion volume.

The code uses `NaN` checks for validation, but it does not validate `Infinity`, enforce ISO-specific field formats, or verify timestamp freshness. Production ingestion should confirm that all numeric values are finite and apply market, revision, zone, and timestamp rules required by the upstream ISO contract.

## Interview takeaway

I would place normalization, deduplication, and bounded buffering before persistent storage. I would create deduplication keys from stable market identity fields and the revision, and use a TTL so replay protection does not grow without limit.

For the staging buffer, I would choose overflow behavior according to the business requirement. `DROP_OLDEST` preserves the newest telemetry but may lose historical observations; `REJECT_NEWEST` preserves existing records but requires backpressure or retry handling for incoming ticks.

In production, I would also use a shared replay ledger across instances, finite-number and domain validation, metrics for invalid and duplicate records, overflow counters, and a durable queue or database transaction if accepted ticks must survive process restarts.
