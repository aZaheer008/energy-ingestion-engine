# Day 52 - Portfolio Project 8: Cross-Runtime Risk Bridge and Columnar Dispatcher

## Project overview

This portfolio project combines the Week 8 cross-runtime contract and columnar bridge work into a post-flush orchestration boundary. `CrossRuntimeRiskBridge` coordinates TimescaleDB persistence, live WebSocket gateway broadcast, columnar IPC compute dispatch, quarantine capture, and pipeline metrics.

The result demonstrates how a normalized RTM batch can move through storage, live market fan-out, and a Python, Polars, or Rust compute worker without placing every integration detail in the ingestion daemon.

## What we added to the code

The bridge constructs an `ArrowColumnarBridge` and a `ResilientBridgeDispatcher` around the supplied transport client. It also accepts optional Nodal LMP storage and Grid Feed Gateway facades.

`handleFlushedBatch()` receives a normalized tick batch and batch ID. If storage is supplied, it persists the batch through `NodalLmpStorageSubsystem` and uses the returned tick count as the persisted count. If no storage facade is supplied, the pipeline assumes the input tick count was persisted by another caller.

The gateway broadcast is controlled by `broadcastToGateway`. When enabled and a gateway facade exists, the batch is sent to the live feed after storage handling. The result records whether the gateway received the broadcast.

Compute dispatch is controlled by `dispatchToComputeGrid`. When enabled, the resilient dispatcher packs the normalized ticks into columnar IPC, sends them through the transport client, retries transient failures, validates ACK counts, caches acknowledgements, and returns a dispatch report.

The quarantine callback records each rejected or exhausted batch reason and tick keys in an in-memory DLQ log. The pipeline result reports the total quarantined key count, and metrics expose batch count, DLQ entry count, and dispatcher credits/retries.

The standalone demo uses a mock transport, processes two ticks, accepts one and rejects one, and prints the pipeline result, DLQ entry, and metrics.

## Practical note

The facade is a composition boundary, not a complete live gRPC or Rust/Python compute service. The transport client is injected, so the current demo does not authenticate or connect to a real gRPC server.

The storage and gateway facades are optional. In a production deployment, missing storage or gateway collaborators should be an explicit configuration error if the corresponding feature flag is enabled. The current code can silently treat a missing optional facade as disabled behavior.

The source replica ID is stored in pipeline configuration, but the current transport and batch envelope do not automatically place that ID in a gRPC or IPC message. The Protobuf contract includes a source replica ID, so a real transport adapter must map it consistently.

The in-memory DLQ log is process-local and not durable. It is useful for demonstration and operator inspection, but a production system needs persistent quarantine records, replay ownership, and exact rejected row or key identifiers.

The current partial-rejection mapping in the dispatcher assumes the last N ticks correspond to the worker rejection count. The cross-runtime bridge cannot improve that mapping without a worker ACK containing exact rejected indexes or keys.

## Interview takeaway

I would present this project as a post-flush orchestration boundary. Storage remains authoritative, live gateway broadcast is independent, and compute dispatch is a resilient optional stage.

I would keep feature flags and optional collaborators explicit. If a production configuration enables storage, gateway broadcast, or compute dispatch, the required facade or transport should be present and validated at startup.

For production, I would add a real gRPC/IPC transport adapter, source replica identity in batch metadata, durable DLQ and replay, exact worker rejection keys, distributed ACK caching or a batch ledger, and integration tests across TypeScript, Python/Polars, and Rust. The current project demonstrates composition and control flow, but it does not prove cross-runtime transport or durable end-to-end delivery.
