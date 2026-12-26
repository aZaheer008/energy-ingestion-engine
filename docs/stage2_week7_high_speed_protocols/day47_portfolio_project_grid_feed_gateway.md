# Day 47 - Portfolio Project 7: High-Speed Grid Feed Gateway

## Project overview

This portfolio project combines the Week 7 WebSocket components into one `GridFeedGateway` facade. The gateway coordinates local topic fan-out, client heartbeat liveness, monotonic sequence recovery, binary delta framing, cross-replica pub/sub distribution, and optional TimescaleDB snapshot fallback.

The result is a composed live-market feed boundary for trading desks. It is a demonstration of the gateway architecture rather than a complete production WebSocket server integration.

## What we added to the code

The gateway constructs a topic fan-out hub, sequence recovery manager, binary delta codec, and backplane scaler during service bootstrap. It also keeps an optional Nodal LMP storage subsystem available for deep-gap snapshot hydration.

The backplane starts before local connections are accepted. Each WebSocket client is admitted with a replica connection limit, initial topic subscriptions, and heartbeat state.

Control frames handle topic subscriptions, pong liveness messages, and reconnect resume requests. Topic subscriptions update the reverse topic index. Pong frames reset the client's missed-ping state. Resume frames ask the sequence manager for replay or snapshot recovery.

A replay response sends sequenced frames directly to the reconnecting socket. A snapshot-required response queries the optional TimescaleDB-backed storage subsystem for latest zone ticks, if available, and sends snapshot metadata to the client.

Committed ticks enter through `broadcastCommittedTicks()`. The backplane scaler sequences each tick by topic, publishes an envelope to the shared pub/sub channel, deduplicates received redelivery, and fans the tick into the local topic hub.

The binary codec and hub work alongside the backplane path. The codec encodes compact frame candidates, while the current local demo still delivers JSON frames through the hub. These components show the intended wire-format extension point; an integration must consistently choose JSON or binary delivery for a given client.

The gateway also provides heartbeat sweeps and client disconnect handling. Stale clients are closed and removed by the scaler, which releases admission capacity and heartbeat/topic state.

## Practical note

The gateway does not create or attach a real Fastify WebSocket route. Socket upgrade, authentication, control-frame transport, ping/pong framework events, TLS termination, and graceful process shutdown must be implemented by the server layer.

The snapshot fallback is optional and currently only reports a snapshot count. It does not provide a versioned snapshot plus a replay handoff marker. A production client could miss or duplicate ticks if the snapshot and replay stream are not coordinated around the same sequence boundary.

Control-message parsing has been made defensive, but protocol authorization remains absent. Topics should be authenticated and scoped to permitted ISO or zone values. Reconnect sequence inputs should also be bounded to prevent invalid or excessively deep recovery requests.

The heartbeat sweep timer can be disabled in the demo or configured in a running server. `stop()` clears the interval, but real shutdown should also drain sockets, unsubscribe from the backplane, close active connections, and wait for in-flight publishes or writes.

The loopback smoke test demonstrates composition but not Redis/NATS transport, distributed sequencing, durable replay, or multiple replicas. Those behaviors require integration tests and a real backplane implementation.

## Interview takeaway

I would present this gateway as a composition of separate protocol components. The hub owns local topic fan-out, the sequence manager owns liveness and reconnect state, the codec owns compact wire framing, and the scaler owns cross-replica distribution and admission.

I would define the control protocol explicitly: subscribe topics, pong messages, resume sequence requests, replay frames, and snapshot handoff. JSON frames are easiest to adopt initially; binary frames require shared dictionaries, version negotiation, and cross-language round-trip validation.

For production, I would add authenticated topic subscriptions, durable broker or Redis-backed replay, distributed sequence identity, snapshot sequencing, graceful draining, heartbeat integration with the WebSocket framework, bounded message sizes, and load-balanced autoscaling based on connection and backplane lag metrics.
