# Day 39 - Idempotent Bulk Upserts, Conflict Resolution, and Batch Framing

## Project overview

This exercise connects the ISO ingestion daemon's downstream flush path to the TimescaleDB `rtm_lmp_ticks` table. It uses bounded chunks, parameterized SQL, and PostgreSQL conflict handling so replays can write safely without inserting duplicate market ticks.

The goal is to protect the database from oversized flush statements while keeping each Day 36 ring-buffer batch traceable and retryable.

## What we added to the code

The `TimescaleLmpUpserter` is constructed with a SQL executor and a default chunk size of 1,000 ticks. The constructor rejects a zero or negative chunk size because it cannot safely divide a batch into that size.

On every flush, `upsertBatch()` returns an empty summary when the batch is empty. Otherwise, it splits the ticks into fixed chunks and processes each chunk through a separate PostgreSQL transaction.

The transaction sequence begins with `BEGIN`, executes one parameterized multi-row `INSERT`, and ends with `COMMIT`. If the insert or commit fails, the upserter attempts `ROLLBACK`, increments `failedChunks`, and rethrows the original database error. A rollback failure is logged implicitly by being ignored because preserving the original insert or transaction error is more useful to the caller.

The SQL builder flattens the UTC timestamp, ISO, node ID, zone, revision, and LMP from each tick into placeholders. This avoids embedding raw values in SQL text and prevents string parsing or SQL injection from entering the database path.

The conflict target matches the table identity: ISO, node ID, UTC timestamp, and revision. When the exact identity already exists, `ON CONFLICT` updates the zone, LMP, and ingestion timestamp instead of creating a duplicate row. Negative LMP values remain valid double-precision values.

The implementation does not currently add a numeric `WHERE EXCLUDED.revision >= rtm_lmp_ticks.revision` guard. Revision ordering is represented by the identity because the table key includes the revision number: revision 0 and revision 1 are separate identities. An application or database rule is still needed if it must decide which revision is current or prevent an older operational message from replacing the highest revision.

The standalone demo uses a mock SQL executor and a chunk size of two. It demonstrates that three ticks are processed in two SQL chunks and reports the total, successful chunks, and failed chunks.

## Practical note

Chunking trades one large transaction for several smaller transactions. This limits parameter counts and lock duration, but it is not an atomic flush of the complete ring-buffer batch. If chunk one commits and chunk two fails, the caller receives a partial success and should reconcile or quarantine both the failed chunk and duplicate replay behavior carefully.

The upserter throws on the first failed chunk. The daemon caller can quarantine failed ticks, but the current summary cannot identify which chunk failed or return partial success details beyond the final counters. Production code should include chunk identifiers, retry attempts, and durable batch state.

The exact conflict key protects replay of the same identity. It does not infer whether a settlement revision is newer or final. A revision ordering guard may be added when the market contract defines current, corrected, and final states. If it is added, it must compare revision and/or status separately and update aggregate and retention workflows accordingly.

The mock smoke test verifies SQL execution sequencing but cannot prove database constraints, transaction behavior, or TimescaleDB compatibility. Those should be validated against a test PostgreSQL/TimescaleDB instance.

## Interview takeaway

I would use fixed-size transaction chunks for bulk RTM writes to control parameter limits, WAL use, and lock duration. Each row would be parameterized rather than interpolated into SQL.

I would define idempotency from the table's stable identity fields and map that identity to `ON CONFLICT`. Because the revision is part of the key in this design, replaying the exact same ISO, node, interval, and revision is safe, while a different revision remains a separate row.

I would not claim that the current SQL is a complete revision-ordering system. Higher-level settlement rules must determine whether revision 1 supersedes revision 0 or whether both must remain in the ledger. In production, I would add explicit market revision/status rules, partial-batch recovery, durable retries, metrics for commits and rollbacks, and database integration tests.
