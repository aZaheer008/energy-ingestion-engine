# Day 33 - Webhooks, Streaming Parsers, and Backpressure Management

## Project overview

This exercise processes high-volume ISO webhook and telemetry data without first loading an entire payload into memory. It uses line-delimited NDJSON parsing, batches valid records for downstream writes, and pauses the upstream stream when the downstream sink has too much work in flight.

The goal is to keep bursts of market messages from overwhelming the Node.js event loop or a slower ledger or time-series database.

## What we added to the code

The `StreamingWebhookProcessor` reads a Node.js `Readable` stream incrementally. It combines incoming chunks with a temporary buffer because one chunk may end before the JSON record ends. Complete newline-separated lines are parsed one at a time, while any unfinished trailing line remains buffered for the next chunk.

Valid telemetry ticks are collected in a pending batch until the configured batch size is reached. The batch is then passed to `writeBatch`, a promise-based downstream writer. Moving the batch out of `pendingBatch` before writing prevents the same records from being written again while the write is pending.

The processor tracks `inFlight` by adding the number of records in every batch and removing that number in a `finally` block after the write settles. This count remains accurate even when `writeBatch` throws or rejects.

The in-flight count also drives backpressure. When it reaches the high-water mark of 16 records, the upstream stream is paused. The processor waits while in-flight work remains above the low-water mark of 4 records. Once the count reaches 4 or fewer, the stream resumes.

The NDJSON parser validates the required node ID, timestamp, zone, and LMP fields. It converts the LMP to a number and accepts signed values such as negative prices. Invalid JSON or malformed ticks are counted in `droppedInvalid` instead of entering the downstream batch.

## Practical note

Streaming avoids allocating one giant intermediate body, but buffering and batching still consume memory. The line buffer, pending batch, and downstream in-flight writes all need bounded limits. Production code should also apply an upper limit to individual frame size and protect against a stream that never supplies a newline.

The current backpressure loop uses a short timer to observe the in-flight count. It does not prevent a new batch from being added while the upstream stream is paused, so concurrent or separate callers should be serialized or additional admission control should be added before using this processor under multi-consumer production traffic.

The `writeBatch` function is supplied as a dependency. In the demo, it simulates a slower downstream sink with a 25 ms delay. The processor does not know whether the downstream system has physically confirmed the write; it only knows whether the supplied promise completed successfully or rejected.

## Interview takeaway

I would parse webhook payloads incrementally instead of waiting for and buffering the entire response. I would validate each NDJSON frame at the ingestion boundary, preserve valid signed market prices, batch records for efficient writes, and use high and low watermarks to apply backpressure.

The key resilience benefit is bounded pressure: when downstream writes slow down, upstream consumption pauses before memory and in-flight work grow without limit. In a production system, I would add frame-size limits, serialized admission, structured error handling, and metrics for pause duration, dropped records, batch sizes, and downstream latency.
