# Day 50 - Rust/Python FFI and Polars Ingestion Worker

## Project overview

This exercise introduces a Python compute worker for the custom framed columnar batches produced in Day 49. `ArrowIpcRiskWorker` validates the IPC header, extracts typed columns, excludes masked rows, and calculates per-node LMP summaries.

The worker can use Polars for vectorized grouping when it is installed. It also has a pure-Python fallback so a minimal environment can still process batches.

## What we added to the code

The worker first checks that the frame has at least a 12-byte header. It reads the magic and metadata/payload lengths as three unsigned big-endian 32-bit values. The default strict magic check rejects unknown frame signatures.

The metadata section is parsed as JSON. The worker reads the batch ID, row count, ISO and zone dictionaries, and node IDs. It also verifies that the declared Protocol IPC version is supported.

The payload is sliced into five typed columns: ISO codes, zone codes, revisions, timestamp milliseconds, and LMP values. The remaining bytes are interpreted as a per-row validity mask.

For each row, the worker checks the corresponding validity bit. Masked-out rows increase `quarantined_rows` and are excluded from risk aggregation. Valid rows are converted into a plain dictionary and then grouped as ISO, zone, and node ID.

The Polars path builds a DataFrame and calculates row count, minimum LMP, maximum LMP, mean LMP, and latest maximum revision. The pure-Python path creates the same summary shape by grouping rows into buckets and applying native Python aggregation.

The returned batch result contains the batch ID, accepted row count, quarantined row count, and a list of per-node summaries. The standalone smoke test constructs a compatible two-row frame and prints the result.

## Practical note

This implementation is a Python worker for a custom columnar frame, not Rust FFI, Apache Arrow IPC, or a complete gRPC server. It demonstrates the bridge and aggregation responsibilities, but native Rust/Python binding and official Arrow array decoding would require separate implementation.

The frame layout is endianness-sensitive. The sender and receiver must use the same byte order for zone codes, revisions, timestamps, and LMP values. Cross-runtime tests should run both positive and negative prices and verify exact 32-bit and 64-bit decoding.

The worker should validate dictionary bounds, payload lengths, row-count limits, and finite numeric values before indexing arrays. Without these checks, malformed metadata or a truncated column can raise an index or unpacking error instead of producing an explicit quarantine or protocol result.

Polars grouping order is not guaranteed to match the insertion order of the fallback path. Production consumers should sort summaries explicitly if they require deterministic row order across environments. The worker's summary currently uses the maximum revision, not a settlement-status or wall-clock ingestion rule.

The validity mask represents row eligibility, but quarantined rows are not returned individually with their source index or rejection reason. The batch result can report counts, but it would need structured quarantine details for full DLQ or audit behavior.

## Interview takeaway

I would validate the custom IPC header and declared lengths before slicing any column. The same row count should determine each column size, and the validity mask should be applied before mean or percentile calculations.

I would prefer Polars or another vectorized engine for grouped aggregation across large batches. A pure-Python fallback is useful for minimal environments, but it should produce the same summary fields and deterministic ordering whenever both paths are tested.

In production, I would add cross-runtime interoperability tests, strict bounds checking, explicit quarantine reasons, stable summary sorting, official Arrow or shared-memory support if true zero-copy is required, and a Rust/Python FFI or gRPC transport around the worker interface.
