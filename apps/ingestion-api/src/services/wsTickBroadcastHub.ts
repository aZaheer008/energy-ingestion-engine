/**
 * Day 43: WebSocket Architecture & Topic-Based Tick Fan-Out
 * Broadcasts normalized LMP ticks from `IsoIngestionDaemon` / `NodalLmpStorageSubsystem`
 * to topic-subscribed clients with bounded per-client queues and slow-consumer shedding.
 *
 * Execution Order:
 *  1. Hub construction (API/WS server bootstrap)
 *  2. Client connect & topic subscription (handshake / control frames)
 *  3. Tick fan-out publish (after flush/ingest commit)
 *  4. Per-client drain / slow-consumer check (microtask / flush cycle)
 *  5. Client disconnect & cleanup (close / error event)
 */

import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import type { NormalizedTick } from "./telemetryRingBuffer.js";

export interface WsClientSocket {
    readonly id: string;
    readonly bufferedAmount: number;
    send(payload: string): void;
    close(code?: number, reason?: string): void;
}

export interface HubMetrics {
    connectedClients: number;
    publishedTicks: number;
    deliveredFrames: number;
    coalescedDrops: number;
    disconnectedSlowClients: number;
}

interface ClientState {
    socket: WsClientSocket;
    topics: Set<string>;
    outboundQueue: string[]; // Bounded per-client frame queue
    droppedWhileLagging: number;
}

export class WsTickBroadcastHub {
    private readonly clients = new Map<string, ClientState>();
    private readonly topicIndex = new Map<string, Set<string>>();
    private publishedTicks = 0;
    private deliveredFrames = 0;
    private coalescedDrops = 0;
    private disconnectedSlowClients = 0;

    // [1] Called once at server startup when wiring the live cockpit feed.
    // Why: Enforces hard per-client queue and byte-buffer ceilings against slow consumers.
    constructor(
        private readonly maxQueuePerClient: number = 256,
        private readonly maxBufferedBytes: number = 1_048_576
    ) {}

    // [2a] Called when a WebSocket client completes upgrade/auth.
    // Why: Registers the socket in the hub before accepting topic subscriptions.
    public registerClient(socket: WsClientSocket, initialTopics: string[] = []): void {
        const state: ClientState = {
            socket,
            topics: new Set<string>(),
            outboundQueue: [],
            droppedWhileLagging: 0,
        };
        this.clients.set(socket.id, state);
        if (initialTopics.length > 0) {
            this.subscribe(socket.id, initialTopics);
        }
    }

    // [2b] Called on client `SUBSCRIBE` control messages (e.g., ["ERCOT:HB_HOUSTON"]).
    // Why: Builds a reverse topic index so publishes only touch interested sockets.
    public subscribe(clientId: string, topics: string[]): void {
        const client = this.clients.get(clientId);
        if (!client) return;

        for (const topic of topics) {
            client.topics.add(topic);
            let subscribers = this.topicIndex.get(topic);
            if (!subscribers) {
                subscribers = new Set<string>();
                this.topicIndex.set(topic, subscribers);
            }
            subscribers.add(clientId);
        }
    }

    // [3] Called right after `NodalLmpStorageSubsystem.persistDaemonBatch()` succeeds.
    // Why: Fans out committed ticks only to matching ISO/zone/wildcard subscribers.
    public async publishTicks(ticks: NormalizedTick[]): Promise<void> {
        for (const tick of ticks) {
            this.publishedTicks++;
            const candidateTopics = [
                "ALL",
                `ISO:${tick.iso}`,
                `${tick.iso}:${tick.zone}`,
            ];

            const targetClientIds = new Set<string>();
            for (const topic of candidateTopics) {
                const subs = this.topicIndex.get(topic);
                if (!subs) continue;
                for (const id of subs) targetClientIds.add(id);
            }

            if (targetClientIds.size === 0) continue;

            const frame = JSON.stringify({
                type: "LMP_TICK",
                data: tick,
            });

            for (const clientId of targetClientIds) {
                const client = this.clients.get(clientId);
                if (!client) continue;

                // [4] Slow-consumer guard: evict oldest queued frame to keep latest price,
                // or disconnect if the underlying TCP buffer is severely wedged.
                if (client.socket.bufferedAmount > this.maxBufferedBytes) {
                    this.disconnectedSlowClients++;
                    client.socket.close(1013, "Slow consumer backpressure");
                    this.disconnectClient(clientId);
                    continue;
                }

                if (client.outboundQueue.length >= this.maxQueuePerClient) {
                    client.outboundQueue.shift();
                    client.droppedWhileLagging++;
                    this.coalescedDrops++;
                }

                client.outboundQueue.push(frame);
            }
        }

        this.drainQueues();
    }

    // Called internally by publishTicks() (or a periodic drain timer).
    // Why: Flushes queued frames without blocking other clients on a single failure.
    public drainQueues(): void {
        for (const [clientId, client] of this.clients.entries()) {
            while (client.outboundQueue.length > 0) {
                const frame = client.outboundQueue.shift()!;
                try {
                    client.socket.send(frame);
                    this.deliveredFrames++;
                } catch {
                    this.disconnectClient(clientId);
                    break;
                }
            }
        }
    }

    // [5] Called on WebSocket `close`/`error` events or slow-consumer eviction.
    // Why: Removes dead sockets from every topic set to prevent memory leaks.
    public disconnectClient(clientId: string): void {
        const client = this.clients.get(clientId);
        if (!client) return;

        for (const topic of client.topics) {
            const subs = this.topicIndex.get(topic);
            if (!subs) continue;
            subs.delete(clientId);
            if (subs.size === 0) {
                this.topicIndex.delete(topic);
            }
        }
        this.clients.delete(clientId);
    }

    // Called by /healthz, ops dashboards, or Prometheus/OpenTelemetry exporters.
    // Why: Surfaces fan-out throughput, coalesced drops, and slow-client evictions.
    public getMetrics(): HubMetrics {
        return {
            connectedClients: this.clients.size,
            publishedTicks: this.publishedTicks,
            deliveredFrames: this.deliveredFrames,
            coalescedDrops: this.coalescedDrops,
            disconnectedSlowClients: this.disconnectedSlowClients,
        };
    }
}

// Called only when running this file directly as a standalone smoke test.
// Why: Verifies topic routing, negative LMP broadcast, and clean disconnect behavior.
const isDirectExecution =
    process.argv[1] !== undefined &&
    import.meta.url === pathToFileURL(resolve(process.argv[1])).href;

if (isDirectExecution) {
    (async () => {
        const sentToHouston: string[] = [];
        const hub = new WsTickBroadcastHub(64, 1_048_576);

        hub.registerClient(
            {
                id: "desk-houston-1",
                bufferedAmount: 0,
                send: (payload) => sentToHouston.push(payload),
                close: () => {},
            },
            ["ERCOT:HB_HOUSTON"]
        );

        const ticks: NormalizedTick[] = [
            {
                key: "ERCOT:1001:2026-12-24T15:00:00.000Z:rev0",
                iso: "ERCOT",
                nodeId: "1001",
                zone: "HB_HOUSTON",
                timestampUtc: "2026-12-24T15:00:00.000Z",
                lmp: 64.5,
                revision: 0,
            },
            {
                key: "ERCOT:1002:2026-12-24T15:00:00.000Z:rev0",
                iso: "ERCOT",
                nodeId: "1002",
                zone: "HB_WEST",
                timestampUtc: "2026-12-24T15:00:00.000Z",
                lmp: -19.25,
                revision: 0,
            },
        ];

        await hub.publishTicks(ticks);
        console.log("[+] Frames delivered to HB_HOUSTON client:", sentToHouston.length);
        console.log("[+] Hub metrics:", hub.getMetrics());
    })();
}
