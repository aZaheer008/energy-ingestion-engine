# Day 37 - Hypertables, Time/Space Chunking, and Compression Policies

## Project overview

This exercise moves Real-Time Market LMP storage from ordinary relational tables or manually managed daily partitions into a TimescaleDB hypertable. The target table, `rtm_lmp_ticks`, stores canonical five-minute market observations with an identity that distinguishes ISO, node, interval timestamp, and revision.

The goal is to keep recent RTM writes fast and easy to scan while allowing older time ranges to be divided, compressed, and maintained automatically.

## What we added to the code

The migration begins by enabling the TimescaleDB extension. It then creates the `rtm_lmp_ticks` table when it does not already exist. The table stores the UTC interval timestamp, ISO, node ID, zone, revision, signed LMP, and ingestion timestamp. The double-precision LMP column accepts negative prices as well as positive prices.

Each record is identified by the combination of ISO, node ID, UTC timestamp, and revision. A unique constraint on these four fields makes repeated ingestion or daemon replay safe: the first record is accepted and later writes of the same identity are rejected rather than duplicated.

The UTC timestamp becomes the hypertable range key with a one-day chunk interval. TimescaleDB creates internal chunks so recent and historical data are physically grouped by time. This can improve range scans and keep maintenance work, such as compression, focused on individual chunks instead of the entire table.

The migration adds a descending node lookup index on ISO, node ID, and UTC timestamp. This index supports recent-tick lookups and node-scoped time ranges. It complements the table identity constraint and should not replace query-plan testing for real workloads.

Columnar compression is enabled for the hypertable. Rows are segmented by ISO, node ID, and zone, and ordered by descending UTC timestamp inside compressed segments. Segmenting this way keeps compressed blocks focused on a node or market hub, while timestamp ordering helps range scans and recent-point queries.

Finally, the migration registers an automated compression policy. Chunks older than seven days are eligible for compression. The policy is registered once and the TimescaleDB background worker performs the work automatically.

## Practical note

The SQL is migration infrastructure, not application code executed by the ingestion daemon. It should run against TimescaleDB after the extension and database are available, in the migration or bootstrap order shown in the file.

The one-day chunk interval is a learning default. Chunk size must be calibrated from tick volume, active retention, concurrent writes, and query patterns. A chunk that is too small creates many objects; one that is too large leaves less operational isolation and more work within each chunk.

The unique constraint protects repeated exact identities, but it is not a complete settlement-revision policy. A new revision creates a distinct key, so application rules determine which revision is current. Ingestion and analytics should not assume that maximum revision always means valid final settlement without separate market or status validation.

Compression is appropriate after revisions stabilize and the chunk is old enough. It changes storage and update behavior, so late corrections or updates may require chunk decompression or may be more expensive than writes to the hot region. The recent seven-day window provides time for corrections before compression.

## Interview takeaway

I would use a hypertable when time is the primary access and maintenance dimension. The UTC timestamp is the range key, while ISO, node, and revision provide the stable market identity.

I would choose chunk size from workload measurements rather than naming a one-size-fits-all value. A daily chunk is a practical balance for five-minute RTM data in this exercise because it limits chunk span and makes retention or compression jobs manageable.

I would enable compression only after defining the revision and correction process. Segmenting by ISO, node, and zone improves locality for market queries, and ordering by descending timestamp supports range-oriented analytics. Automated compression policies reduce manual maintenance, while monitoring chunk count, compression ratio, and query latency confirms that the policy is helping rather than hurting.
