# Day 43 - WebSocket Architecture and Topic-Based Tick Fan-Out

## Project overview

This exercise introduces a topic-based WebSocket broadcasting hub for committed Real-Time Market LMP ticks. It accepts normalized ticks from the ingestion and storage pipeline and sends relevant updates to trading-desktop clients with persistent socket connections.

The hub is designed to separate market fan-out from database persistence while protecting the application from clients that cannot consume frames as quickly as they arrive.

## What we added to the code

`WsTickBroadcastHub` maintains a client registry and a reverse topic index. A client can subscribe to `ALL`, an ISO topic such as `ISO:ERCOT`, or a nodal market zone topic such as `ERCOT:HB_HOUSTON`.

When a tick is published, the hub builds three candidate topics and adds matching client IDs to a deduplicated target set. A client subscribed to more than one matching topic receives one frame for that tick rather than multiple duplicate frames.

Each client has a bounded outbound queue. When the queue reaches its configured maximum, the hub removes its oldest queued frame and counts the lagging update as coalesced. This preserves newer market information instead of allowing an unbounded in-memory backlog.

The hub also checks the socket's buffered byte count. If it exceeds the configured maximum, the hub increments the slow-client counter, closes the socket with a backpressure close code and reason, and removes the client from all topic subscriptions.

The `drainQueues()` method sends queued frames and increments the delivered-frame metric. If a socket send throws, the client is disconnected and the remaining queue is abandoned. On explicit close or error handling, `disconnectClient()` removes the client from both the client registry and every subscribed topic set.

The standalone demo registers a Houston subscriber, publishes a Houston tick and a West tick, and reports that only one frame reaches the Houston client.

## Practical note

The hub is an in-process fan-out component. It does not create or manage the HTTP/WebSocket server upgrade itself, and subscriptions are not authenticated or authorized in this file. A production Fastify or framework integration would need socket upgrade authentication, topic authorization, heartbeat handling, and TLS or reverse-proxy configuration.

Queue coalescing can discard stale frames permanently. It is appropriate for an evolving latest-price display, but it is not an order, audit, or settlement delivery mechanism. Clients that require guaranteed historical delivery need a durable broker or replay protocol.

The frame sender and underlying transport determine backpressure timing. The outbound queue is drained only through `publishTicks()` or an explicit `drainQueues()` call. A real deployment should integrate sending with socket readiness and a periodic or event-driven drain loop.

Buffered bytes and queue length are separate limits. A client can exceed queue depth or TCP buffered bytes; both conditions need monitoring. The demo socket interface is intentionally small and does not implement protocol-level ping, pong, compression, or framework-specific close events.

## Interview takeaway

I would use topic fan-out to avoid broadcasting every market tick to every socket. Reverse topic indexes allow the hub to find only the clients interested in the ISO or ISO-zone pair.

For slow consumers, I would enforce both a frame queue limit and an underlying transport buffer limit. Queue overflow may coalesce stale frames, while severe transport backpressure should evict the client instead of allowing memory growth. Cleanup must remove disconnected clients from every topic set.

I would position WebSockets as a live market view, not as a durable event log. Production deployment would add authenticated topics, rate and connection limits, heartbeat monitoring, metrics for drop and disconnect rates, and broker-backed recovery where guaranteed replay matters.
