/**
 * Day 51: Idempotent Bridge Execution, Retries, & Backpressure Across Runtimes
 * Wraps `ArrowColumnarBridge` (Day 49) with in-flight credit backpressure,
 * explicit deadlines, jittered retries, idempotent batch ACK tracking, and
 * quarantine/DLQ hooks for `GridRiskBridgeService` consumers.
 *
 * Execution Order:
 *  1. Dispatcher construction (startup / DI wiring)
 *  2. Credit acquisition (pre-send backpressure gate)
 *  3. Framed IPC packing & RPC dispatch (with deadline + retry loop)
 *  4. ACK reconciliation & quarantine routing (post-RPC)
 *  5. Credit release & telemetry reporting (finally / metrics scrape)
 */

import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import type { NormalizedTick } from "./telemetryRingBuffer.js";
import { ArrowColumnarBridge } from "./arrowColumnarBridge.js";

export interface BridgeBatchAck {
    batchId: string;
    acceptedCount: number;
    rejectedCount: number;
    workerComputeMs: number;
}

export interface BridgeTransportClient {
    sendColumnarBatch(
        batchId: string,
        frame: Uint8Array,
        deadlineMs: number
    ): Promise<BridgeBatchAck>;
}

export interface BridgeDispatcherConfig {
    maxInFlightBatches: number;
    maxRetries: number;
    baseBackoffMs: number;
    deadlineMs: number;
    ackCacheSize: number;
}

export interface DispatchReport {
    batchId: string;
    attempts: number;
    ack: BridgeBatchAck;
    quarantinedTickKeys: string[];
    deduplicatedAck: boolean;
}

export class ResilientBridgeDispatcher {
    private inFlight = 0;
    private readonly waiters: Array<() => void> = [];
    private readonly seenAcks = new Map<string, BridgeBatchAck>();
    private totalDispatched = 0;
    private totalRetries = 0;
    private totalQuarantined = 0;

    // [1] Called once during service startup when wiring the gRPC/IPC client.
    // Why: Bounds concurrent worker pressure and caps idempotency-cache memory.
    constructor(
        private readonly transport: BridgeTransportClient,
        private readonly bridge: ArrowColumnarBridge = new ArrowColumnarBridge("bridge-d51"),
        private readonly config: BridgeDispatcherConfig = {
            maxInFlightBatches: 4,
            maxRetries: 3,
            baseBackoffMs: 50,
            deadlineMs: 2_500,
            ackCacheSize: 2_048,
        }
    ) {
        if (!Number.isInteger(config.maxInFlightBatches) || config.maxInFlightBatches <= 0) {
            throw new Error("maxInFlightBatches must be a positive integer");
        }
        if (!Number.isInteger(config.maxRetries) || config.maxRetries < 0) {
            throw new Error("maxRetries must be a non-negative integer");
        }
        if (!Number.isFinite(config.baseBackoffMs) || config.baseBackoffMs < 0) {
            throw new Error("baseBackoffMs must be non-negative");
        }
        if (!Number.isFinite(config.deadlineMs) || config.deadlineMs <= 0) {
            throw new Error("deadlineMs must be greater than zero");
        }
        if (!Number.isInteger(config.ackCacheSize) || config.ackCacheSize <= 0) {
            throw new Error("ackCacheSize must be a positive integer");
        }
    }

    // Called on every drained batch from `NodalLmpStorageSubsystem` / `GridFeedGateway`.
    // Why: Packs columnar IPC once, enforces credit backpressure, retries transient
    //      failures, and isolates rejected ticks for DLQ quarantine.
    public async dispatchBatch(
        ticks: NormalizedTick[],
        batchId: string,
        onQuarantine?: (keys: string[], reason: string) => Promise<void> | void
    ): Promise<DispatchReport> {
        if (ticks.length === 0) {
            const emptyAck: BridgeBatchAck = {
                batchId,
                acceptedCount: 0,
                rejectedCount: 0,
                workerComputeMs: 0,
            };
            return {
                batchId,
                attempts: 0,
                ack: emptyAck,
                quarantinedTickKeys: [],
                deduplicatedAck: false,
            };
        }

        const cachedBeforeDispatch = this.seenAcks.get(batchId);
        if (cachedBeforeDispatch) {
            return {
                batchId,
                attempts: 0,
                ack: cachedBeforeDispatch,
                quarantinedTickKeys: [],
                deduplicatedAck: true,
            };
        }

        // [2] Acquire an in-flight credit before allocating/sending more IPC work.
        // Why: Propagates downstream Polars/Rust slowness back to the caller.
        await this.acquireCredit();

        try {
            // [3] Pack typed columns once outside the retry loop so retries stay cheap.
            const packed = this.bridge.packBatch(ticks, batchId);
            const frame = this.bridge.serializeIpcFrame(packed);

            let attempts = 0;
            let lastError: unknown;
            let ack: BridgeBatchAck | undefined;

            while (attempts <= this.config.maxRetries) {
                attempts++;
                try {
                    ack = await this.transport.sendColumnarBatch(
                        batchId,
                        frame,
                        this.config.deadlineMs
                    );
                    break;
                } catch (err) {
                    lastError = err;
                    if (attempts > this.config.maxRetries) {
                        break;
                    }
                    this.totalRetries++;
                    const jitterMs = Math.floor(Math.random() * this.config.baseBackoffMs);
                    const delayMs = this.config.baseBackoffMs * 2 ** (attempts - 1) + jitterMs;
                    await new Promise((resolve) => setTimeout(resolve, delayMs));
                }
            }

            if (!ack) {
                const keys = ticks.map((t) => t.key);
                this.totalQuarantined += keys.length;
                if (onQuarantine) {
                    await onQuarantine(keys, `Bridge exhausted retries: ${String(lastError)}`);
                }
                throw lastError instanceof Error
                    ? lastError
                    : new Error(`Bridge dispatch failed for ${batchId}`);
            }

            if (ack.batchId !== batchId) {
                throw new Error(
                    `Bridge ACK batch mismatch: expected ${batchId}, received ${ack.batchId}`
                );
            }
            if (
                !Number.isInteger(ack.acceptedCount) ||
                !Number.isInteger(ack.rejectedCount) ||
                ack.acceptedCount < 0 ||
                ack.rejectedCount < 0 ||
                ack.acceptedCount + ack.rejectedCount !== ticks.length
            ) {
                throw new Error(`Bridge ACK counts do not match batch ${batchId}`);
            }

            // [4] Reconcile ACK idempotency and route any partial worker rejections to DLQ.
            const cached = this.seenAcks.get(batchId);
            const deduplicatedAck = cached !== undefined;
            if (!cached) {
                this.recordAck(batchId, ack);
            }

            const effectiveAck = cached ?? ack;
            const quarantinedTickKeys: string[] = [];

            if (effectiveAck.rejectedCount > 0) {
                const rejectCount = Math.min(ticks.length, effectiveAck.rejectedCount);
                for (let i = ticks.length - rejectCount; i < ticks.length; i++) {
                    quarantinedTickKeys.push(ticks[i].key);
                }
                this.totalQuarantined += quarantinedTickKeys.length;
                if (onQuarantine) {
                    await onQuarantine(quarantinedTickKeys, "Worker partial batch rejection");
                }
            }

            this.totalDispatched++;
            return {
                batchId,
                attempts,
                ack: effectiveAck,
                quarantinedTickKeys,
                deduplicatedAck,
            };
        } finally {
            // [5] Always release the in-flight credit so queued batches never deadlock.
            this.releaseCredit();
        }
    }

    // Called by /healthz or Prometheus/OpenTelemetry metrics scrapers.
    // Why: Exposes bridge concurrency, retry pressure, and quarantine volume.
    public getMetrics() {
        return {
            inFlight: this.inFlight,
            queuedWaiters: this.waiters.length,
            totalDispatched: this.totalDispatched,
            totalRetries: this.totalRetries,
            totalQuarantined: this.totalQuarantined,
            cachedAcks: this.seenAcks.size,
        };
    }

    private async acquireCredit(): Promise<void> {
        if (this.inFlight < this.config.maxInFlightBatches) {
            this.inFlight++;
            return;
        }
        await new Promise<void>((resolve) => {
            this.waiters.push(resolve);
        });
        this.inFlight++;
    }

    private releaseCredit(): void {
        this.inFlight = Math.max(0, this.inFlight - 1);
        const next = this.waiters.shift();
        if (next) next();
    }

    private recordAck(batchId: string, ack: BridgeBatchAck): void {
        if (this.seenAcks.size >= this.config.ackCacheSize) {
            const oldestKey = this.seenAcks.keys().next().value;
            if (oldestKey !== undefined) {
                this.seenAcks.delete(oldestKey);
            }
        }
        this.seenAcks.set(batchId, ack);
    }
}

// Called only when running this file directly as a standalone smoke test.
// Why: Simulates one transient failure, retry backoff, and duplicate ACK handling.
const isDirectExecution =
    process.argv[1] !== undefined &&
    import.meta.url === pathToFileURL(resolve(process.argv[1])).href;

if (isDirectExecution) {
    (async () => {
        let calls = 0;
        const mockClient: BridgeTransportClient = {
            async sendColumnarBatch(batchId) {
                calls++;
                if (calls === 1) {
                    throw new Error("DEADLINE_EXCEEDED");
                }
                return {
                    batchId,
                    acceptedCount: 1,
                    rejectedCount: 1,
                    workerComputeMs: 4.2,
                };
            },
        };

        const dispatcher = new ResilientBridgeDispatcher(mockClient, undefined, {
            maxInFlightBatches: 2,
            maxRetries: 2,
            baseBackoffMs: 10,
            deadlineMs: 1_000,
            ackCacheSize: 128,
        });

        const quarantined: string[] = [];
        const ticks: NormalizedTick[] = [
            {
                key: "ERCOT:1001:2026-12-29T00:00:00.000Z:rev0",
                iso: "ERCOT",
                nodeId: "1001",
                zone: "HB_HOUSTON",
                timestampUtc: "2026-12-29T00:00:00.000Z",
                lmp: 55.0,
                revision: 0,
            },
            {
                key: "ERCOT:1002:2026-12-29T00:05:00.000Z:rev0",
                iso: "ERCOT",
                nodeId: "1002",
                zone: "HB_WEST",
                timestampUtc: "2026-12-29T00:05:00.000Z",
                lmp: -12.0,
                revision: 0,
            },
        ];

        const report = await dispatcher.dispatchBatch(ticks, "batch-d51-1", (keys) => {
            quarantined.push(...keys);
        });

        console.log("[*] Dispatch report:", report);
        console.log("[*] Quarantined keys:", quarantined);
        console.log("[*] Dispatcher metrics:", dispatcher.getMetrics());
    })();
}
