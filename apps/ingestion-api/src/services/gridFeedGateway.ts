/**
 * Day 47: Portfolio Project #7 – High-Speed Grid Feed Gateway
 * Unifies Week 7 (Days 43–46) into a single live-feed gateway:
 *  - WsTickBroadcastHub (topic fan-out & slow-consumer shedding)
 *  - WsSequenceRecoveryManager (heartbeats, sequencing, gap replay/snapshot)
 *  - WsBinaryDeltaCodec (48-byte binary framing & delta LMPs)
 *  - WsBackplaneScaler (cross-replica pub/sub, edge dedupe, admission caps)
 *
 * Execution Order:
 *  1. Gateway construction (API/WS server bootstrap)
 *  2. Backplane startup & client admission (handshake / upgrade)
 *  3. Control-frame dispatch (SUBSCRIBE, RESUME, PONG)
 *  4. Post-commit tick broadcast (after NodalLmpStorageSubsystem flush)
 *  5. Heartbeat sweep & client teardown (periodic timer / close event)
 */

import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import type { NormalizedTick } from "./telemetryRingBuffer.js";
import type { NodalLmpStorageSubsystem } from "./nodalLmpStorageSubsystem.js";
import {
    WsTickBroadcastHub,
    type WsClientSocket,
} from "./wsTickBroadcastHub.js";
import {
    WsSequenceRecoveryManager,
    type RecoveryResponse,
} from "./wsSequenceRecoveryManager.js";
import { WsBinaryDeltaCodec } from "./wsBinaryDeltaCodec.js";
import {
    WsBackplaneScaler,
    type BackplaneTransport,
    type ScalerConfig,
} from "./wsBackplaneScaler.js";

export type ClientControlMessage =
    | { type: "SUBSCRIBE"; topics: string[] }
    | { type: "RESUME"; topic: string; lastSeenSeq: number }
    | { type: "PONG" };

export interface GatewayConfig extends ScalerConfig {
    heartbeatSweepIntervalMs: number;
}

export class GridFeedGateway {
    public readonly hub: WsTickBroadcastHub;
    public readonly sequencer: WsSequenceRecoveryManager;
    public readonly codec: WsBinaryDeltaCodec;
    public readonly scaler: WsBackplaneScaler;
    private sweepTimer?: ReturnType<typeof setInterval>;

    // [1] Called once during server bootstrap before accepting WS upgrades.
    // Why: Wires local fan-out, sequence recovery, binary codec, cross-replica
    //      backplane scaling, and optional DB snapshot fallback into one facade.
    constructor(
        private readonly config: GatewayConfig,
        transport: BackplaneTransport,
        private readonly storage?: NodalLmpStorageSubsystem
    ) {
        this.hub = new WsTickBroadcastHub(256, 1_048_576);
        this.sequencer = new WsSequenceRecoveryManager(512, 15_000, 2);
        this.codec = new WsBinaryDeltaCodec();
        this.scaler = new WsBackplaneScaler(
            config,
            transport,
            this.hub,
            this.sequencer,
            this.codec
        );
    }

    // [2a] Called during service startup to subscribe to the shared backplane and
    // start the periodic heartbeat liveness sweep.
    // Why: Ensures replicas receive committed ticks and evict half-open sockets.
    public async start(): Promise<void> {
        await this.scaler.start();
        if (!this.sweepTimer && this.config.heartbeatSweepIntervalMs > 0) {
            this.sweepTimer = setInterval(() => {
                this.runHeartbeatSweep();
            }, this.config.heartbeatSweepIntervalMs);
        }
    }

    // Called during graceful shutdown / test teardown.
    // Why: Clears the interval timer so Node exits cleanly without dangling handles.
    public stop(): void {
        if (this.sweepTimer) {
            clearInterval(this.sweepTimer);
            this.sweepTimer = undefined;
        }
    }

    // [2b] Called on WebSocket upgrade/auth.
    // Why: Enforces replica connection caps before registering subscriptions.
    public connectClient(socket: WsClientSocket, initialTopics: string[] = []): boolean {
        return this.scaler.admitClient(socket, initialTopics);
    }

    // [3] Called on every incoming control frame from a connected trading terminal.
    // Why: Handles topic subscriptions, PONG liveness updates, and gap recovery/resync.
    public async handleControlMessage(
        clientId: string,
        socket: WsClientSocket,
        rawJson: string,
        nowMs: number = Date.now()
    ): Promise<RecoveryResponse | null> {
        let msg: unknown;
        try {
            msg = JSON.parse(rawJson) as unknown;
        } catch {
            return null;
        }

        if (!msg || typeof msg !== "object" || !("type" in msg)) {
            return null;
        }

        const control = msg as Partial<Record<keyof ClientControlMessage, unknown>>;
        if (control.type === "PONG") {
            this.sequencer.recordPong(clientId, nowMs);
            return null;
        }

        if (
            control.type === "SUBSCRIBE" &&
            "topics" in msg &&
            Array.isArray(msg.topics) &&
            msg.topics.every((topic): topic is string => typeof topic === "string")
        ) {
            this.hub.subscribe(clientId, msg.topics);
            return null;
        }

        if (
            control.type === "RESUME" &&
            "topic" in msg &&
            typeof msg.topic === "string" &&
            "lastSeenSeq" in msg &&
            typeof msg.lastSeenSeq === "number" &&
            Number.isInteger(msg.lastSeenSeq) &&
            msg.lastSeenSeq >= 0
        ) {
            const recovery = this.sequencer.resolveRecovery(msg.topic, msg.lastSeenSeq);
            if (recovery.mode === "REPLAY") {
                for (const frame of recovery.frames) {
                    socket.send(JSON.stringify(frame));
                }
                return recovery;
            }

            // Deep-gap fallback: hydrate latest zone ticks from TimescaleDB if available.
            const [iso, zone] = msg.topic.split(":");
            const snapshotRows =
                this.storage && iso && zone
                    ? await this.storage.getLatestZoneTicks(iso, zone, 30)
                    : [];

            socket.send(
                JSON.stringify({
                    type: "SNAPSHOT_REQUIRED",
                    topic: msg.topic,
                    requestedAfterSeq: msg.lastSeenSeq,
                    oldestAvailableSeq: recovery.oldestAvailableSeq,
                    snapshotCount: snapshotRows.length,
                })
            );
            return recovery;
        }

        return null;
    }

    // [4] Called by `IsoIngestionDaemon` after `NodalLmpStorageSubsystem.persistDaemonBatch()`.
    // Why: Publishes sequenced ticks to the backplane so all WS replicas fan out deltas.
    public async broadcastCommittedTicks(ticks: NormalizedTick[]): Promise<void> {
        await this.scaler.publishToBackplane(ticks);
    }

    // [5a] Called periodically by `start()`'s sweep timer (or manually in tests).
    // Why: Closes half-open sockets that missed ping/pong deadlines.
    public runHeartbeatSweep(nowMs: number = Date.now()): string[] {
        const staleIds = this.sequencer.collectStaleClients(nowMs);
        for (const id of staleIds) {
            this.disconnectClient(id, 1001, "Heartbeat timeout");
        }
        return staleIds;
    }

    // [5b] Called on WebSocket close/error or heartbeat eviction.
    // Why: Releases admission capacity, topic subscriptions, and heartbeat state.
    public disconnectClient(clientId: string, code = 1000, reason = "Closed"): void {
        void code;
        void reason;
        this.scaler.releaseClient(clientId);
    }

    // Called by /healthz, metrics scrapers, or autoscaler hooks.
    // Why: Aggregates replica admission, edge dedupe, and local hub delivery stats.
    public getMetrics() {
        return this.scaler.getMetrics();
    }
}

// Called only when running this file directly as a standalone smoke test.
// Why: Exercises connect, SUBSCRIBE, broadcast, RESUME replay, and heartbeat sweep.
const isDirectExecution =
    process.argv[1] !== undefined &&
    import.meta.url === pathToFileURL(resolve(process.argv[1])).href;

if (isDirectExecution) {
    (async () => {
        const listeners: Array<(payload: string) => Promise<void> | void> = [];
        const loopbackTransport: BackplaneTransport = {
            async subscribe(_channel: string, handler: (payload: string) => Promise<void> | void) {
                listeners.push(handler);
            },
            async publish(_channel: string, payload: string) {
                for (const fn of listeners) await fn(payload);
            },
        };

        const gateway = new GridFeedGateway(
            {
                replicaId: "gateway-1",
                channelName: "grid.rtm.ticks",
                maxLocalConnections: 100,
                edgeDedupWindowSize: 256,
                preferBinaryFrames: true,
                heartbeatSweepIntervalMs: 0, // Disable background timer in smoke test
            },
            loopbackTransport
        );

        await gateway.start();

        const inbox: string[] = [];
        const sock: WsClientSocket = {
            id: "trader-1",
            bufferedAmount: 0,
            send: (p: string) => inbox.push(p),
            close: () => {},
        };

        gateway.connectClient(sock, ["ERCOT:HB_HOUSTON"]);
        await gateway.handleControlMessage(
            sock.id,
            sock,
            JSON.stringify({ type: "SUBSCRIBE", topics: ["ERCOT:HB_HOUSTON"] })
        );

        const sample: NormalizedTick[] = [
            {
                key: "ERCOT:1001:2026-12-26T16:00:00.000Z:rev0",
                iso: "ERCOT",
                nodeId: "1001",
                zone: "HB_HOUSTON",
                timestampUtc: "2026-12-26T16:00:00.000Z",
                lmp: 61.75,
                revision: 0,
            },
        ];

        await gateway.broadcastCommittedTicks(sample);
        const recovery = await gateway.handleControlMessage(
            sock.id,
            sock,
            JSON.stringify({ type: "RESUME", topic: "ERCOT:HB_HOUSTON", lastSeenSeq: 0 })
        );

        console.log("[*] Inbox count:", inbox.length);
        console.log("[*] Recovery response:", recovery?.mode);
        console.log("[*] Gateway metrics:", gateway.getMetrics());
        gateway.stop();
    })();
}
