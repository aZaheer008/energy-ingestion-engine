# Day 56 - Security, Authentication, Replay Protection, and Operational Runbooks

## Project overview

This exercise adds a security guard for the WebSocket gateway and cross-runtime bridge boundary. `GatewaySecurityGuard` verifies authenticated principal topic ACLs, control-frame size limits, token expiry, clock-skewed replay windows, nonce uniqueness, and rejection counters.

The companion operational runbook gives first-response checks for event-time lag, quarantine spikes, and authentication or replay denials.

## What we added to the code

The guard stores active client principals in memory. A principal contains the client ID, desk, allowed topic list, and expiry epoch. Allowed topics can be exact topics, wildcard `*`, or prefix wildcard entries ending in `:*`.

`registerPrincipal()` binds a verified client to its topic entitlements. `revokePrincipal()` removes the principal when a token is revoked or the socket is closed.

`authorizeTopics()` first checks the raw control-frame UTF-8 byte length. Oversized frames are denied before parsing. It then requires an active principal and verifies that the principal has not expired.

For requested topics, exact ACL entries match exactly. A prefix wildcard such as `ERCOT:*` permits topics beginning with `ERCOT:`. A wildcard `*` permits all topics. Any unauthorized requested topic returns a forbidden-topic denial.

`verifyReplayWindow()` checks an issued timestamp against the current time and configured clock-skew tolerance. A timestamp outside the allowed window is denied as replay detected.

The guard also stores seen nonces with expiry timestamps. A duplicate nonce is denied, while a nonce first seen within the replay window is recorded. Expired nonce entries are evicted before a new check.

The nonce cache has a fixed maximum size. When full, the oldest nonce entry is removed before adding a new nonce. Rejection counters are grouped by reason code for audit summaries.

The standalone demo registers an ERCOT-only desk, allows an ERCOT topic, denies a PJM topic, accepts a nonce once, rejects its replay, and prints the audit summary.

## Operational triage runbook

### Event-time lag SLO breach

1. Confirm the upstream ISO API status and expected RTM interval schedule.
2. Check `IsoIngestionDaemon` circuit-breaker state and recent retry or timeout logs.
3. Inspect `ResilientBridgeDispatcher` in-flight credits, queued waiters, and retry pressure.
4. Verify UTC clock synchronization and source timestamp freshness.
5. Check storage and WebSocket fan-out stage timings to identify whether lag is upstream or downstream.

### DLQ or quarantine spike

1. Inspect `ArrowIpcRiskWorker` validity-mask rejections and batch quarantine counts.
2. Verify timestamp, revision, ISO, zone, node ID, and signed LMP normalization.
3. Check the worker ACK for exact rejected indexes or keys, not only a rejection count.
4. Drain quarantined keys in bounded batches and preserve the original reason.
5. Confirm that replay does not duplicate accepted rows or overwrite a newer revision.

### Authentication or replay denial

1. Check token expiry and the desk's allowed topic ACL.
2. Confirm NTP or UTC clock synchronization across gateway replicas.
3. Verify nonce uniqueness and issued-at timestamp behavior for the control or bridge client.
4. Check for duplicate backplane redelivery or a client retry using the same nonce.
5. Review rejection counters for `UNAUTHENTICATED`, `EXPIRED`, `PAYLOAD_TOO_LARGE`, `FORBIDDEN_TOPIC`, and `REPLAY_DETECTED`.

## Practical note

The guard is an in-process security component. Principals and nonce state are local to one process and are not shared across replicas. A distributed deployment needs a shared revocation and nonce ledger or a gateway-level authentication service.

The guard verifies topic ACLs and replay inputs, but it does not verify a cryptographic token signature or mTLS identity. Authentication must happen before `registerPrincipal()` is called.

The replay window uses a timestamp and nonce, but it does not bind the nonce to a batch ID, source replica, payload hash, or topic. A nonce can be reused for a different signed payload unless the caller's signing protocol includes those fields.

Prefix wildcard matching uses a string prefix. An allowed topic `ERCOT:*` permits `ERCOT:` and every topic beginning with `ERCOT:`; it does not validate that the requested topic is a well-formed ISO-zone topic.

The nonce cache eviction policy removes the oldest map entry, but the map insertion order is not necessarily a chronological expiry order. Expired entries are evicted before cache-size enforcement, yet the oldest inserted nonce may remain longer than a newer nonce with a shorter or different expiry.

## Interview takeaway

I would authenticate a client before registering its principal, then authorize every requested topic against an explicit desk ACL. A wildcard should be used only for a trusted administrative principal.

I would bind replay protection to a nonce, issued timestamp, clock-skew window, and payload or batch identity. A nonce cache should be shared across replicas or use a durable/central replay ledger when a distributed gateway may receive the same signed request on another node.

I would expose rejection counters by reason code and keep runbooks close to the telemetry. Event lag, quarantine, and replay denials have different root causes, so the first response should verify upstream freshness, worker validity/revision rules, and authentication clock or nonce behavior separately.
