# Day 51 - Idempotent Bridge Execution, Retries, and Backpressure Across Runtimes

## Project overview

This exercise wraps columnar IPC batch dispatches with downstream resilience. `ResilientBridgeDispatcher` limits concurrent work, applies deadlines and jittered retries, caches worker acknowledgements, validates ACK counts, and quarantines rejected ticks.

The result provides a controlled bridge between TypeScript ingestion and Python, Polars, or Rust compute workers. It protects the caller from an oversized burst and from repeatedly resending packets after the bridge has already accepted an idempotent batch.

## What we added to the code

The dispatcher is constructed with a transport client, an Arrow-style columnar bridge, and capacity/retry settings. It validates maximum in-flight batches, retry count, base backoff, deadline, and ACK cache size at construction.

Before dispatching a batch, the dispatcher acquires an in-flight credit. If the configured capacity is full, it queues a waiter instead of allocating another bridge frame. Release always occurs in `finally`, even after transport or quarantine errors, and a queued caller receives the next available credit.

The dispatcher packs and serializes the IPC frame once outside the retry loop. A retry sends the same frame again, avoiding repeated typed-column conversion and serialization.

The retry loop allows the configured initial attempt plus retry count. It uses exponential backoff and random jitter based on the configured base delay. Transient transport failures are retried until ACK success or retry exhaustion.

The ACK cache is checked before dispatch. If a batch ID already has an acknowledgement, the dispatcher returns the cached result without sending to the transport and marks the report as deduplicated.

Every successful ACK must have the requested batch ID and accepted plus rejected counts that total the submitted tick count. A mismatch is treated as an invalid bridge response rather than a successful dispatch.

Partial worker rejection is reported by quarantine keys. In the current implementation, the dispatcher selects the last N ticks corresponding to the rejection count. This is a provisional mapping, not a worker-supplied list of exact rejected keys.

Transport exhaustion quarantines every tick in the batch and rethrows the original error or a bridge-specific error. Optional quarantine callbacks receive the keys and reason so a caller can route them to DLQ storage or alerting.

## Practical note

The credit semaphore is process-local and bounds only calls in this dispatcher instance. It does not coordinate multiple gateway replicas or distributed worker pressure. Redis, NATS, or gRPC flow control may also be needed at the transport boundary.

Jittered retry protects upstream workers from synchronized retry bursts, but retrying a batch does not prove idempotency at the transport or worker layer. Both sender and worker must share a stable batch ID and deduplication contract.

The ACK cache is bounded and in-memory. Its entries disappear on process restart and are not shared across replicas. A duplicate batch received after cache eviction may be sent again, even when the worker has already processed it.

The current partial-rejection mapping assumes rejected rows correspond to the last N ticks in the submitted batch. Production worker ACKs should return exact rejected indexes or keys. Without that detail, quarantining the wrong tick would be worse than quarantine only by batch.

ACK validation checks batch ID and row counts, but it does not verify worker compute time, a per-row result, or durable persistence. Those guarantees depend on the worker and storage protocol.

## Interview takeaway

I would use an in-flight credit limit before a runtime bridge dispatch. It gives downstream backpressure a local stop signal and prevents the gateway from adding unbounded RPC work while workers remain slow or unavailable.

I would serialize the IPC batch once, retry the same frame with deadlines and jitter, and cache accepted ACKs. A repeat of a batch ID should return the known result without unnecessary transport work.

I would keep rejected and exhausted batches in quarantine records. Worker acknowledgement should include exact row or key rejection data rather than only a count. For production, I would add shared ACK caching or a durable batch ledger, distributed backpressure, circuit breaking, and transport-specific retry classification.
