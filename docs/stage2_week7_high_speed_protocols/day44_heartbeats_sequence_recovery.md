# Day 44 - Connection Heartbeats, Sequence Numbers, and Gap Recovery

## Project overview

This exercise extends the Day 43 WebSocket fan-out hub with client liveness and reconnect recovery. `WsSequenceRecoveryManager` adds monotonic topic sequences, bounded replay rings, heartbeat tracking, and a snapshot fallback when a reconnect gap is too old to replay.

The result gives trading-desk clients a way to detect missing frames and recover short disconnect windows without requiring every unbounded update to remain available in memory.

## What we added to the code

The manager creates an independent replay state for each topic. Every frame receives the next sequence number for that topic and a published UTC timestamp. Frames are appended to a bounded ring, and the oldest frame is removed when the configured replay capacity is reached.

When a reconnecting client sends its last seen sequence, the manager calculates the next expected sequence. If the requested frame range is still available in the ring, it returns a replay response containing the beginning sequence, ending sequence, and missed frames.

If the requested sequence is newer than the ring but no newer frames are available, the recovery response remains replay-based with an empty frame list and a bounded sequence range. If the next expected sequence is older than the oldest frame in the ring, the manager returns a snapshot-required response with the oldest available sequence.

This distinction separates short reconnect gaps from deep gaps. A deep gap cannot be safely reconstructed from the bounded in-memory ring, so the client must obtain a current database snapshot or another authoritative state source.

The heartbeat state tracks a client's last pong time and missed-ping count. `trackClient()` initializes the client, `recordPong()` resets missed ping failures and updates the last-pong time, and `collectStaleClients()` identifies clients that need eviction after repeated timed-out ping intervals.

The manager also validates replay capacity, ping timeout, missed-ping limit, and last-seen sequence inputs. Invalid configuration or recovery values produce explicit errors instead of silently creating negative or unbounded behavior.

## Practical note

Sequence numbers are monotonic only within a topic managed by the same process. They are not a durable global event log or a distributed delivery guarantee. Multiple server instances need shared sequencing or broker-owned sequence metadata to provide consistent topic gaps across restarts and load balancing.

The replay ring is bounded and process-local. A service restart or ring eviction clears unavailable history, so snapshot fallback must connect to an authoritative database or replay source. The ring should not be described as persistent recovery storage.

Heartbeat timeout and missed-ping values are independent controls. A timeout defines when a ping can be considered unanswered; the missed-ping threshold defines how many timeout cycles are allowed before eviction. Both values should align with network and WebSocket framework behavior.

The current snapshot response does not include snapshot data itself. It only directs the client to resynchronize. A production protocol should include a snapshot request type, snapshot version or sequence marker, and a method to avoid replaying frames already represented in the snapshot.

## Interview takeaway

I would sequence every WebSocket topic frame and require clients to report their last accepted sequence after reconnecting. For a short gap, I would replay frames retained in a bounded ring; for a gap outside that retention window, I would force a snapshot resync.

I would monitor heartbeat pong responses separately from application message activity. An idle trading client may still send a pong and must not be considered disconnected solely because it has received no market frames.

I would keep sequence recovery and heartbeat liveness as transport-state components, while snapshots remain authoritative application-state reconstruction. In production, I would add shared sequence generation, durable replay storage or broker offsets, snapshot versioning, and protection against replay during snapshot handoff.
