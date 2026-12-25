/**
 * Day 44: Connection Heartbeats, Sequence Numbers, & Gap-Recovery / Snapshot Replay
 * Complements `WsTickBroadcastHub` (Day 43) with monotonic per-topic sequence
 * numbering, a bounded replay ring for short reconnect gaps, heartbeat liveness
 * tracking, and snapshot-fallback directives.
 *
 * Execution Order:
 *  1. Manager construction (WS server startup)
 *  2. Frame sequencing & replay buffering (on every broadcast publish)
 *  3. Client resume / gap-recovery request (on reconnect / RESYNC message)
 *  4. Heartbeat sweep (periodic liveness interval)
 *  5. Client teardown (on timeout / close)
 */

import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import type { NormalizedTick } from "./telemetryRingBuffer.js";

export interface SequencedTickFrame {
    type: "LMP_TICK";
    topic: string;
    seq: number;
    publishedAtUtc: string;
    data: NormalizedTick;
}

export type RecoveryResponse =
    | { mode: "REPLAY"; topic: string; fromSeq: number; toSeq: number; frames: SequencedTickFrame[] }
    | { mode: "SNAPSHOT_REQUIRED"; topic: string; requestedAfterSeq: number; oldestAvailableSeq: number };

interface TopicReplayState {
    nextSeq: number;
    ring: SequencedTickFrame[];
}

interface HeartbeatClient {
    clientId: string;
    lastPongMs: number;
    missedPings: number;
}

export class WsSequenceRecoveryManager {
    private readonly topics = new Map<string, TopicReplayState>();
    private readonly heartbeats = new Map<string, HeartbeatClient>();

    // [1] Called once at WS gateway startup.
    // Why: Bounds replay memory per topic and sets deterministic liveness thresholds.
    constructor(
        private readonly replayCapacityPerTopic: number = 512,
        private readonly pingTimeoutMs: number = 15_000,
        private readonly maxMissedPings: number = 2
    ) {
        if (!Number.isInteger(replayCapacityPerTopic) || replayCapacityPerTopic <= 0) {
            throw new Error("replayCapacityPerTopic must be a positive integer");
        }
        if (!Number.isFinite(pingTimeoutMs) || pingTimeoutMs <= 0) {
            throw new Error("pingTimeoutMs must be greater than zero");
        }
        if (!Number.isInteger(maxMissedPings) || maxMissedPings <= 0) {
            throw new Error("maxMissedPings must be a positive integer");
        }
    }

    // [2] Called right before `WsTickBroadcastHub.publishTicks()` sends a tick.
    // Why: Assigns a monotonic sequence number and caches recent frames for short-gap replay.
    public sequenceAndRecord(
        topic: string,
        tick: NormalizedTick,
        nowMs: number = Date.now()
    ): SequencedTickFrame {
        let state = this.topics.get(topic);
        if (!state) {
            state = { nextSeq: 1, ring: [] };
            this.topics.set(topic, state);
        }

        const frame: SequencedTickFrame = {
            type: "LMP_TICK",
            topic,
            seq: state.nextSeq++,
            publishedAtUtc: new Date(nowMs).toISOString(),
            data: tick,
        };

        if (state.ring.length >= this.replayCapacityPerTopic) {
            state.ring.shift(); // Evict oldest frame to preserve bounded RAM.
        }
        state.ring.push(frame);
        return frame;
    }

    // [3] Called when a reconnecting client sends `RESUME { topic, lastSeenSeq }`.
    // Why: Replays missed deltas if still in the ring; otherwise forces a DB snapshot resync.
    public resolveRecovery(topic: string, lastSeenSeq: number): RecoveryResponse {
        if (!Number.isInteger(lastSeenSeq) || lastSeenSeq < 0) {
            throw new Error("lastSeenSeq must be a non-negative integer");
        }

        const state = this.topics.get(topic);
        if (!state || state.ring.length === 0) {
            return {
                mode: "SNAPSHOT_REQUIRED",
                topic,
                requestedAfterSeq: lastSeenSeq,
                oldestAvailableSeq: 1,
            };
        }

        const oldestAvailableSeq = state.ring[0].seq;
        const expectedNextSeq = lastSeenSeq + 1;

        if (expectedNextSeq < oldestAvailableSeq) {
            return {
                mode: "SNAPSHOT_REQUIRED",
                topic,
                requestedAfterSeq: lastSeenSeq,
                oldestAvailableSeq,
            };
        }

        const frames = state.ring.filter((f) => f.seq >= expectedNextSeq);
        const toSeq = frames.length > 0 ? frames[frames.length - 1].seq : lastSeenSeq;

        return {
            mode: "REPLAY",
            topic,
            fromSeq: expectedNextSeq,
            toSeq,
            frames,
        };
    }

    // Called on client connect to initialize heartbeat tracking.
    // Why: Gives every socket a baseline `lastPongMs` before the first ping sweep.
    public trackClient(clientId: string, nowMs: number = Date.now()): void {
        this.heartbeats.set(clientId, {
            clientId,
            lastPongMs: nowMs,
            missedPings: 0,
        });
    }

    // Called whenever a client replies with a WebSocket `PONG`.
    // Why: Resets missed-ping counters so healthy but quiet desks aren't evicted.
    public recordPong(clientId: string, nowMs: number = Date.now()): void {
        const entry = this.heartbeats.get(clientId);
        if (!entry) return;
        entry.lastPongMs = nowMs;
        entry.missedPings = 0;
    }

    // [4] Called by a periodic timer (e.g., every 5–10s) across connected sockets.
    // Why: Identifies half-open sockets that exceeded `pingTimeoutMs` / `maxMissedPings`.
    public collectStaleClients(nowMs: number = Date.now()): string[] {
        const stale: string[] = [];

        for (const [clientId, entry] of this.heartbeats.entries()) {
            if (nowMs - entry.lastPongMs > this.pingTimeoutMs) {
                entry.missedPings++;
                if (entry.missedPings >= this.maxMissedPings) {
                    stale.push(clientId);
                }
            }
        }

        return stale;
    }

    // [5] Called on WebSocket close or stale-client eviction.
    // Why: Prevents leaked heartbeat records after sockets disconnect.
    public untrackClient(clientId: string): void {
        this.heartbeats.delete(clientId);
    }
}

// Called only when running this file directly as a standalone smoke test.
// Why: Verifies sequence replay, snapshot fallback, and stale-heartbeat detection.
const isDirectExecution =
    process.argv[1] !== undefined &&
    import.meta.url === pathToFileURL(resolve(process.argv[1])).href;

if (isDirectExecution) {
    const mgr = new WsSequenceRecoveryManager(3, 5_000, 2);
    const t0 = 1_700_000_000_000;

    for (let i = 1; i <= 5; i++) {
        mgr.sequenceAndRecord("ERCOT:HB_HOUSTON", {
            key: `ERCOT:1001:t${i}:rev0`,
            iso: "ERCOT",
            nodeId: "1001",
            zone: "HB_HOUSTON",
            timestampUtc: new Date(t0 + i * 5_000).toISOString(),
            lmp: 50 + i,
            revision: 0,
        }, t0 + i * 1_000);
    }

    console.log("[*] Short gap recovery (after seq 3):", mgr.resolveRecovery("ERCOT:HB_HOUSTON", 3));
    console.log("[*] Deep gap recovery (after seq 1):", mgr.resolveRecovery("ERCOT:HB_HOUSTON", 1));

    mgr.trackClient("desk-1", t0);
    console.log("[*] Stale after 6s (ping 1):", mgr.collectStaleClients(t0 + 6_000));
    console.log("[*] Stale after 12s (ping 2):", mgr.collectStaleClients(t0 + 12_000));
}
