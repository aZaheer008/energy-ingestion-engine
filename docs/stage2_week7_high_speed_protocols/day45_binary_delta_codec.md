# Day 45 - Binary Framing, Delta Compression, and Low-Overhead Wire Protocols

## Project overview

This exercise replaces repeated JSON tick envelopes with a compact 48-byte binary frame for WebSocket or downstream fan-out traffic. `WsBinaryDeltaCodec` uses fixed-width fields, ISO and zone dictionary codes, sequence and revision values, signed LMP floats, and a calculated LMP delta.

The goal is to reduce serialization overhead and bandwidth while preserving the fields needed to identify and update a nodal market tick.

## What we added to the code

The codec reserves a two-byte LM magic marker and a wire-version byte at the start of every frame. ISO and zone identifiers are stored as numeric codes rather than repeatedly encoded as strings.

Built-in ISO codes are assigned for ERCOT, PJM, and MISO. Zone names are interned in a process-local dictionary and assigned unsigned 16-bit numeric codes. Decoding resolves a zone code through the same codec dictionary or returns an unknown-zone marker if the receiving instance has not learned the code.

Before encoding, the codec compares the tick LMP with the last known LMP for the same normalized tick key. The first appearance has no previous price, so its delta is zero and a previous-LMP flag is not set. Later appearances receive a delta equal to the current LMP minus the previous LMP and set the previous-LMP flag.

The frame layout uses `DataView` to write values in explicit big-endian or native float locations. It stores the magic, version, flags, sequence, ISO code, zone code, compact node identifier, UTC timestamp milliseconds, revision, LMP, delta LMP, and reserved bytes.

The LMP and delta fields use 64-bit floating-point values, so negative market prices such as `-12.5` remain signed numeric values. A separate negative-LMP flag makes the sign immediately visible to lightweight consumers, even though the float itself already stores the sign.

The decoder validates the frame length, wire magic, wire version, ISO code, and numeric ranges. It reconstructs the node identifier, timestamp, revision, LMP, and delta without parsing JSON.

## Practical note

Fixed-width binary framing is not the same as effective compression. The 48-byte frame replaces JSON text only when both endpoints agree on the version, field layout, ISO and zone dictionaries, node-ID mapping, and endianness. A protocol change requires a version or compatibility strategy.

Zone dictionaries are process-local unless negotiated or synchronized. A receiving process that starts with an empty zone dictionary cannot resolve a zone code without receiving the same interning state or a shared dictionary definition.

The node-ID field is fixed to 40 bits in this demonstration. Numeric IDs are retained modulo the field size, while arbitrary string IDs use a 32-bit FNV-style hash. Hashing is not reversible and can create collisions, so it is not suitable as the sole identity for a lossless or settlement-grade protocol.

Delta values are process-local and calculated by tick key. They depend on previous observations already seen by the codec. If a connection restarts or misses a prior frame, the first or newly loaded value may have no previous-LMP context. Clients should treat delta mode as an optimization and retain full-LMP authority.

## Interview takeaway

I would use fixed-width binary framing when JSON parsing and repeated string fields dominate WebSocket bandwidth or CPU costs. `DataView` makes offsets and byte order explicit, and a magic/version header helps reject incompatible frames.

I would separate protocol identity from application identity. ISO, zone, and sequence fields can be compact, but node IDs and revision semantics must be collision-safe and well-defined. Delta values are useful for move direction and bandwidth optimization, not as a replacement for the current LMP.

Before production use, I would add shared dictionaries or explicit payload names, collision-safe node identifiers, finite-number checks on both sides, frame checksums or authentication as required, schema version negotiation, and cross-language round-trip tests for endianness and 40-bit node IDs.
