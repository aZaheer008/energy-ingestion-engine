# Day 49 - Apache Arrow, Columnar IPC, and Zero-Copy Batch Handoffs

## Project overview

This exercise creates a columnar representation of normalized RTM LMP batches for handoff to Python, Polars, or Rust risk workers. `ArrowColumnarBridge` separates row objects into dictionary-coded and typed arrays, validates per-row state, and wraps the columns in a versioned binary IPC frame.

The goal is to reduce repeated object and JSON processing when a batch moves across a TypeScript-to-compute runtime boundary.

## What we added to the code

The bridge packs a list of normalized ticks into one `ColumnarLmpBatch`. It creates separate ISO and zone dictionaries, node-ID strings, ISO codes, zone codes, revision values, UTC epoch milliseconds, signed LMP values, and a validity mask.

Each ISO and zone is interned once per batch. The corresponding code arrays reference dictionary positions, reducing repeated string storage inside the column payload.

Timestamps are converted from UTC strings to epoch milliseconds. Revision values use signed 32-bit integers, and LMP values use float64 fields so negative and fractional prices remain representable.

The validity mask contains one bit per tick. A valid row sets its bit and is eligible for downstream risk calculations. Invalid timestamps, node IDs, revisions, or non-finite LMP values are left invalid or rejected during packing.

The IPC frame has a fixed 12-byte outer header: a four-byte magic value, four-byte metadata length, and four-byte payload length. Metadata is JSON and includes protocol magic, version, batch ID, row count, dictionaries, and node IDs.

The payload stores ISO codes, zone codes, revisions, timestamps, LMP values, and validity bits in row-aligned typed columns. Numeric fields are written explicitly in big-endian order so the frame does not depend on the host machine's native endianness.

The deserializer validates the outer frame length, metadata and payload lengths, protocol magic, protocol version, row count, dictionary arrays, dictionary codes, and finite LMP values. It reconstructs typed arrays and rejects frames that do not match the declared layout.

The standalone demo packs two ticks, including a negative LMP, serializes the frame, decodes it, and reports each row's validity.

## Practical note

This implementation is a custom columnar envelope, not a complete Apache Arrow IPC implementation. It uses Arrow-like columns and batch framing, but it does not emit an official Arrow schema or the standard Arrow IPC dictionary and message format.

Cross-runtime consumers need the same dictionary, column order, field widths, endianness, and validity-mask rules. The JSON metadata can be replaced or adapted, but a protocol identifier and version negotiation remain necessary.

Dictionary codes are batch-local. If two batches use separate dictionaries, a consumer must resolve the codes against the dictionaries in the same frame rather than assume global ISO or zone IDs.

The validity mask prevents invalid rows from participating in a risk calculation, but it does not attach an error reason or quarantine record. Production consumers may need source-row indexes and detailed rejection reasons for DLQ or audit workflows.

Typed arrays reduce repeated JavaScript objects, but the custom JavaScript implementation still copies the metadata and payload while serializing and deserializing. True zero-copy sharing requires a platform-level shared memory or native IPC implementation that can expose the same underlying buffers directly to Python or Rust.

## Interview takeaway

I would use a columnar representation when a compute worker processes hundreds or thousands of similar RTM records. Dictionary coding, fixed-width numbers, validity masks, and contiguous arrays reduce serialization cost and make vectorized processing simpler.

I would distinguish a columnar concept from an Apache Arrow compatibility claim. If interoperability is required across runtimes, I would use official Arrow schema and IPC libraries or a native Arrow Flight/shared-memory bridge rather than claiming that a custom frame is an Arrow IPC file.

I would enforce a magic value, version, exact lengths, typed field widths, dictionary bounds, and finite numeric values before deserialization. For production, I would add schema identifiers, checksums or authentication if required, explicit error reasons, batch and source correlation IDs, and a true native zero-copy transport when performance measurements justify it.
