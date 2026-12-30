/**
 * Day 52: Portfolio Project #8 – Cross-Runtime Risk Bridge & Columnar Dispatcher
 * Unifies Week 8 (Days 48–51) with Week 6 (`NodalLmpStorageSubsystem`) and
 * Week 7 (`GridFeedGateway`) into a single post-flush orchestration boundary:
 *  - grid_risk_bridge.proto contract alignment (batch_id, replica_id, signed LMPs)
 *  - ArrowColumnarBridge (columnar pivoting & framed IPC serialization)
 *  - ResilientBridgeDispatcher (credits, jittered retries, ACK dedupe, DLQ)
 *
 * Execution Order:
 *  1. Bridge construction (daemon / worker bootstrap)
 *  2. Post-flush pipeline execution (DB upsert -> WS fan-out -> columnar RPC)
 *  3. Quarantine / DLQ callback handling (on partial/exhausted rejection)
 *  4. Telemetry & health reporting (/healthz / metrics scrape)
 */

import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import type { NormalizedTick } from "./telemetryRingBuffer.js";
import type { NodalLmpStorageSubsystem } from "./nodalLmpStorageSubsystem.js";
import type { GridFeedGateway } from "./gridFeedGateway.js";
import { ArrowColumnarBridge } from "./arrowColumnarBridge.js";
import {
    ResilientBridgeDispatcher,
    type BridgeTransportClient,
    type DispatchReport,
} from "./resilientBridgeDispatcher.js";

export interface RiskPipelineConfig {
    sourceReplicaId: string;
    batchPrefix: string;
    broadcastToGateway: boolean;
    dispatchToComputeGrid: boolean;
}

export interface RiskPipelineResult {
    batchId: string;
    persistedCount: number;
    gatewayBroadcasted: boolean;
    bridgeDispatch?: DispatchReport;
    quarantinedCount: number;
}

export class CrossRuntimeRiskBridge {
    public readonly bridge: ArrowColumnarBridge;
    public readonly dispatcher: ResilientBridgeDispatcher;
    private readonly dlqLog: Array<{ batchId: string; reason: string; keys: string[] }> = [];
    private batchesProcessed = 0;

    // [1] Called once during service startup after wiring DB and gateway facades.
    // Why: Centralizes columnar packing, credit-gated RPC dispatch, and DLQ capture.
    constructor(
        private readonly config: RiskPipelineConfig,
        transport: BridgeTransportClient,
        private readonly storage?: NodalLmpStorageSubsystem,
        private readonly gateway?: GridFeedGateway
    ) {
        if (!config.sourceReplicaId) {
            throw new Error("sourceReplicaId must not be empty");
        }
        if (!config.batchPrefix) {
            throw new Error("batchPrefix must not be empty");
        }
        this.bridge = new ArrowColumnarBridge(config.batchPrefix);
        this.dispatcher = new ResilientBridgeDispatcher(transport, this.bridge);
    }

    // [2] Passed as the sink flush handler to `IsoIngestionDaemon` (or called per batch).
    // Why: Keeps TimescaleDB persistence authoritative, fans out live ticks without
    //      waiting on risk math, and dispatches columnar IPC to Polars/Rust workers.
    public async handleFlushedBatch(
        ticks: NormalizedTick[],
        batchId: string = `${this.config.batchPrefix}-${Date.now()}`
    ): Promise<RiskPipelineResult> {
        let persistedCount = ticks.length;

        if (this.storage) {
            const upsertSummary = await this.storage.persistDaemonBatch(ticks);
            persistedCount = upsertSummary.totalTicks;
        }

        let gatewayBroadcasted = false;
        if (this.gateway && this.config.broadcastToGateway) {
            await this.gateway.broadcastCommittedTicks(ticks);
            gatewayBroadcasted = true;
        }

        let bridgeDispatch: DispatchReport | undefined;
        let quarantinedCount = 0;

        if (this.config.dispatchToComputeGrid) {
            // [3] Quarantine callback captures partial worker rejections or retry exhaustion.
            bridgeDispatch = await this.dispatcher.dispatchBatch(
                ticks,
                batchId,
                (keys: string[], reason: string) => {
                    this.dlqLog.push({ batchId, reason, keys });
                    quarantinedCount += keys.length;
                }
            );
        }

        this.batchesProcessed++;
        return {
            batchId,
            persistedCount,
            gatewayBroadcasted,
            bridgeDispatch,
            quarantinedCount,
        };
    }

    // [4] Called by /healthz, ops dashboards, or metrics exporters.
    // Why: Exposes end-to-end batch count, DLQ backlog, and dispatcher credits.
    public getMetrics() {
        return {
            sourceReplicaId: this.config.sourceReplicaId,
            batchesProcessed: this.batchesProcessed,
            dlqEntries: this.dlqLog.length,
            dispatcher: this.dispatcher.getMetrics(),
        };
    }

    // Called by ops/replay tooling to inspect quarantined tick keys.
    // Why: Enables targeted reprocessing without re-running clean intervals.
    public getQuarantinedEntries() {
        return [...this.dlqLog];
    }
}

// Called only when running this file directly as a standalone smoke test.
// Why: Verifies flush -> gateway -> columnar IPC -> DLQ wiring without external services.
const isDirectExecution =
    process.argv[1] !== undefined &&
    import.meta.url === pathToFileURL(resolve(process.argv[1])).href;

if (isDirectExecution) {
    (async () => {
        const mockTransport: BridgeTransportClient = {
            async sendColumnarBatch(batchId: string, frame: Uint8Array) {
                return {
                    batchId,
                    acceptedCount: 1,
                    rejectedCount: 1,
                    workerComputeMs: frame.byteLength / 1024,
                };
            },
        };

        const pipeline = new CrossRuntimeRiskBridge(
            {
                sourceReplicaId: "ingest-node-1",
                batchPrefix: "rtm-risk",
                broadcastToGateway: false,
                dispatchToComputeGrid: true,
            },
            mockTransport
        );

        const ticks: NormalizedTick[] = [
            {
                key: "ERCOT:1001:2026-12-29T02:00:00.000Z:rev0",
                iso: "ERCOT",
                nodeId: "1001",
                zone: "HB_HOUSTON",
                timestampUtc: "2026-12-29T02:00:00.000Z",
                lmp: 63.25,
                revision: 0,
            },
            {
                key: "ERCOT:1002:2026-12-29T02:05:00.000Z:rev0",
                iso: "ERCOT",
                nodeId: "1002",
                zone: "HB_WEST",
                timestampUtc: "2026-12-29T02:05:00.000Z",
                lmp: -15.4,
                revision: 0,
            },
        ];

        const result = await pipeline.handleFlushedBatch(ticks, "batch-d52-smoke");
        console.log("[*] Pipeline result:", result);
        console.log("[*] DLQ entries:", pipeline.getQuarantinedEntries());
        console.log("[*] Pipeline metrics:", pipeline.getMetrics());
    })();
}
