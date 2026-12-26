/**
 * Day 46: Multi-Node Pub/Sub Fan-Out, Backplane Scaling, & Load Shedding
 * Coordinates cross-replica LMP tick distribution over a pluggable backplane
 * (e.g., Redis Pub/Sub / NATS), deduplicating envelopes at the edge and
 * enforcing connection/admission load shedding before Portfolio Project #7.
 *
 * Execution Order:
 *  1. Scaler construction (WS gateway startup)
 *  2. Admission & connection gating (handshake / upgrade)
 *  3. Backplane publish (after DB commit on ingestion node)
 *  4. Backplane receive & edge dedupe (on every WS replica)
 *  5. Local hub/sequence fan-out & load-shedding metrics (per tick batch)
 */

import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import type { NormalizedTick } from "./telemetryRingBuffer.js";
import {
    WsTickBroadcastHub,
    type WsClientSocket,
} from "./wsTickBroadcastHub.js";
import { WsSequenceRecoveryManager } from "./wsSequenceRecoveryManager.js";
import { WsBinaryDeltaCodec } from "./wsBinaryDeltaCodec.js";

export interface BackplaneEnvelope {
    originNodeId: string;
    topic: string;
    seq: number;
    tick: NormalizedTick;
}

export interface BackplaneTransport {
    publish(channel: string, payload: string): Promise<void>;
    subscribe(channel: string, handler: (payload: string) => Promise<void> | void): Promise<void>;
}

export interface ScalerConfig {
    replicaId: string;
    channelName: string;
    maxLocalConnections: number;
    edgeDedupWindowSize: number;
    preferBinaryFrames: boolean;
}

export interface ScalerMetrics {
    replicaId: string;
    rejectedConnections: number;
    backplanePublished: number;
    backplaneReceived: number;
    edgeDuplicatesDropped: number;
    localHubMetrics: ReturnType<WsTickBroadcastHub["getMetrics"]>;
}

export class WsBackplaneScaler {
    private readonly seenEnvelopes = new Set<string>();
    private readonly seenOrder: string[] = [];
    private readonly activeClientIds = new Set<string>();
    private activeConnections = 0;
    private rejectedConnections = 0;
    private backplanePublished = 0;
    private backplaneReceived = 0;
    private edgeDuplicatesDropped = 0;

    // [1] Called once during WS gateway bootstrap on each replica.
    // Why: Binds local fan-out (`hub`), gap recovery (`sequencer`), binary codec,
    //      and admission caps into one horizontally scalable coordinator.
    constructor(
        private readonly config: ScalerConfig,
        private readonly transport: BackplaneTransport,
        public readonly hub: WsTickBroadcastHub = new WsTickBroadcastHub(),
        public readonly sequencer: WsSequenceRecoveryManager = new WsSequenceRecoveryManager(),
        public readonly codec: WsBinaryDeltaCodec = new WsBinaryDeltaCodec()
    ) {
        if (!config.replicaId) throw new Error("replicaId must not be empty");
        if (!config.channelName) throw new Error("channelName must not be empty");
        if (!Number.isInteger(config.maxLocalConnections) || config.maxLocalConnections < 0) {
            throw new Error("maxLocalConnections must be a non-negative integer");
        }
        if (!Number.isInteger(config.edgeDedupWindowSize) || config.edgeDedupWindowSize <= 0) {
            throw new Error("edgeDedupWindowSize must be a positive integer");
        }
    }

    // Called during server startup to attach this replica to the shared pub/sub channel.
    // Why: Ensures every WS edge instance receives ticks committed by any ingestion worker.
    public async start(): Promise<void> {
        await this.transport.subscribe(this.config.channelName, async (rawPayload) => {
            await this.handleBackplaneMessage(rawPayload);
        });
    }

    // [2] Called on WebSocket upgrade/auth before registering a socket in `hub`.
    // Why: Sheds excess connections with HTTP/WS policy refusal instead of exhausting RAM.
    public admitClient(socket: WsClientSocket, topics: string[] = []): boolean {
        if (this.activeClientIds.has(socket.id)) {
            return false;
        }
        if (this.activeConnections >= this.config.maxLocalConnections) {
            this.rejectedConnections++;
            socket.close(1013, "Replica at connection capacity");
            return false;
        }

        this.activeConnections++;
        this.activeClientIds.add(socket.id);
        this.hub.registerClient(socket, topics);
        this.sequencer.trackClient(socket.id);
        return true;
    }

    // Called on socket close/error to release admission capacity and clean up state.
    // Why: Keeps `activeConnections` accurate so load balancers can route new desks safely.
    public releaseClient(clientId: string): void {
        if (this.activeClientIds.delete(clientId) && this.activeConnections > 0) {
            this.activeConnections--;
        }
        this.hub.disconnectClient(clientId);
        this.sequencer.untrackClient(clientId);
    }

    // [3] Called on the ingestion/publisher side after `NodalLmpStorageSubsystem` commits.
    // Why: Sequences each tick per topic and ships one envelope to the backplane instead
    //      of duplicating ISO polling across every WS replica.
    public async publishToBackplane(ticks: NormalizedTick[]): Promise<void> {
        for (const tick of ticks) {
            const topic = `${tick.iso}:${tick.zone}`;
            const frame = this.sequencer.sequenceAndRecord(topic, tick);
            const envelope: BackplaneEnvelope = {
                originNodeId: this.config.replicaId,
                topic,
                seq: frame.seq,
                tick,
            };

            await this.transport.publish(this.config.channelName, JSON.stringify(envelope));
            this.backplanePublished++;
        }
    }

    // [4] Called by the backplane subscription callback on every replica.
    // Why: Deduplicates replayed/redelivered envelopes via a bounded LRU-style window
    //      before triggering local WebSocket fan-out.
    public async handleBackplaneMessage(rawPayload: string): Promise<void> {
        this.backplaneReceived++;
        let envelope: BackplaneEnvelope;
        try {
            envelope = JSON.parse(rawPayload) as BackplaneEnvelope;
        } catch {
            return; // Ignore malformed backplane frames rather than crashing the listener.
        }

        if (
            !envelope.originNodeId ||
            !envelope.topic ||
            !Number.isInteger(envelope.seq) ||
            !envelope.tick ||
            !envelope.tick.key
        ) {
            return;
        }

        const dedupKey = `${envelope.originNodeId}:${envelope.topic}:${envelope.seq}:${envelope.tick.key}`;
        if (this.seenEnvelopes.has(dedupKey)) {
            this.edgeDuplicatesDropped++;
            return;
        }
        this.recordSeen(dedupKey);

        // [5] Local fan-out stage: publishes to topic-matched sockets and optionally
        // encodes compact binary frames for low-overhead wire consumers.
        if (this.config.preferBinaryFrames) {
            void this.codec.encodeTickFrame(envelope.seq, envelope.tick);
        }
        await this.hub.publishTicks([envelope.tick]);
    }

    // Called internally by handleBackplaneMessage().
    // Why: Bounds edge deduplication memory during multi-hour market volatility.
    private recordSeen(key: string): void {
        if (this.seenOrder.length >= this.config.edgeDedupWindowSize) {
            const oldest = this.seenOrder.shift();
            if (oldest) this.seenEnvelopes.delete(oldest);
        }
        this.seenOrder.push(key);
        this.seenEnvelopes.add(key);
    }

    // Called by /healthz, Prometheus exporters, or autoscaler hooks.
    // Why: Exposes admission shedding, backplane dedupe ratios, and local hub health.
    public getMetrics(): ScalerMetrics {
        return {
            replicaId: this.config.replicaId,
            rejectedConnections: this.rejectedConnections,
            backplanePublished: this.backplanePublished,
            backplaneReceived: this.backplaneReceived,
            edgeDuplicatesDropped: this.edgeDuplicatesDropped,
            localHubMetrics: this.hub.getMetrics(),
        };
    }
}

// Called only when running this file directly as a standalone smoke test.
// Why: Simulates a loopback backplane with a duplicate replay and connection cap check.
const isDirectExecution =
    process.argv[1] !== undefined &&
    import.meta.url === pathToFileURL(resolve(process.argv[1])).href;

if (isDirectExecution) {
    (async () => {
        const listeners: Array<(payload: string) => Promise<void> | void> = [];
        const loopbackTransport: BackplaneTransport = {
            async subscribe(_channel, handler) {
                listeners.push(handler);
            },
            async publish(_channel, payload) {
                for (const fn of listeners) await fn(payload);
                // Simulate a duplicate redelivery from the backplane.
                for (const fn of listeners) await fn(payload);
            },
        };

        const scaler = new WsBackplaneScaler(
            {
                replicaId: "ws-edge-1",
                channelName: "grid.rtm.ticks",
                maxLocalConnections: 1,
                edgeDedupWindowSize: 128,
                preferBinaryFrames: true,
            },
            loopbackTransport
        );

        await scaler.start();

        const delivered: string[] = [];
        const admitted1 = scaler.admitClient(
            { id: "desk-1", bufferedAmount: 0, send: (p: string) => delivered.push(p), close: () => {} },
            ["ERCOT:HB_HOUSTON"]
        );
        const admitted2 = scaler.admitClient(
            { id: "desk-2", bufferedAmount: 0, send: () => {}, close: () => {} },
            ["ERCOT:HB_HOUSTON"]
        );

        await scaler.publishToBackplane([
            {
                key: "ERCOT:1001:2026-12-26T00:00:00.000Z:rev0",
                iso: "ERCOT",
                nodeId: "1001",
                zone: "HB_HOUSTON",
                timestampUtc: "2026-12-26T00:00:00.000Z",
                lmp: 58.2,
                revision: 0,
            },
        ]);

        console.log("[*] Admitted:", { admitted1, admitted2 });
        console.log("[*] Delivered frames (deduped):", delivered.length);
        console.log("[*] Scaler metrics:", scaler.getMetrics());
    })();
}
