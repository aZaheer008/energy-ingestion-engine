# Day 48 - gRPC and Protobuf Contracts for Low-Latency Grid Bridges

## Project overview

This exercise introduces a schema-first bridge contract between the TypeScript ingestion gateway and the Python, Polars, or Rust compute grid. The contract is defined in `grid_risk_bridge.proto` and uses Protocol Buffers over gRPC so generated clients and servers share field names, types, and wire semantics.

The result is a versioned boundary for moving nodal RTM batches and requesting computed risk snapshots across runtimes.

## What we added to the code

The proto package is `grid.risk.v1`, written in `proto3`. It defines ISO and market enums so runtime code can represent ERCOT, PJM, MISO, RTM, and DAM as protocol values instead of inconsistent strings.

`NodalLmpTick` carries the tick key, ISO, market type, node ID, zone, UTC epoch milliseconds, revision, and signed LMP in USD per MWh. A double is used for LMP, preserving negative prices and fractional values.

`TickBatchRequest` wraps repeated ticks with a batch ID and source replica ID. These identifiers help a compute worker and caller correlate acknowledgements and detect duplicate or replayed batch submissions.

`TickBatchAck` reports the batch ID, accepted and rejected counts, and worker compute time. This gives a streaming caller success and quarantine feedback instead of requiring it to interpret only transport-level success or failure.

`NodalRiskMetric` and `RiskSnapshotResponse` define a computed risk result. They include ISO, zone, node, latest LMP, rolling volatility, and 95 percent value-at-risk in USD per MWh.

The `GridRiskBridgeService` exposes two RPC patterns. `StreamTickBatches` is bidirectional batch streaming, allowing ingestion to send many requests and receive acknowledgements over the same HTTP/2 channel. `GetZoneRiskSnapshot` is a unary read RPC for retrieving a computed risk snapshot.

## Practical note

The proto contract describes the wire format, but it does not implement retry semantics, durable delivery, authentication, TLS, quotas, or result freshness. The TypeScript, Python, and Rust implementations must also agree on UTC conversion, float handling, enum unknown values, batch ordering, and idempotency.

Double precision is useful for signed market prices, but financial calculations may require explicit rounding, decimal-domain rules, or a fixed-point representation at later stages. The proto should not be treated as proof of exchange-accurate arithmetic.

Bidirectional streaming amortizes RPC framing and request setup for large tick bursts. It can also provide backpressure and acknowledgement feedback, but a client still needs timeout, reconnect, and replay policies. The ACK count does not prove database durability unless the worker's durability path is specified.

The contract can evolve by adding fields without reusing or changing existing field numbers. Enum additions must also handle unknown values safely across older and newer runtimes. Removing fields or changing field types can break rolling deployments.

The snapshot RPC currently accepts `TickBatchRequest`, even though it is a read-style call. A cleaner future contract may use a dedicated zone snapshot request containing ISO, zone, as-of time, and node filters instead of reusing an ingestion batch envelope.

## Interview takeaway

I would use Protobuf and gRPC when TypeScript, Python, and Rust services need a high-performance, strongly typed, low-latency bridge. Schema-first code generation prevents hand-written wire formats from drifting across runtimes.

I would batch ticks in streaming RPCs to reduce framing overhead for 5-minute RTM bursts. Each batch would include a stable batch ID and source identity so acknowledgements and retries can be correlated.

I would treat the proto as a versioned compatibility boundary. Rolling deployments should tolerate unknown fields and enums, preserve field numbers, add fields rather than change types, and define idempotency, ACK semantics, TLS, deadlines, and retry behavior outside or alongside the schema.
