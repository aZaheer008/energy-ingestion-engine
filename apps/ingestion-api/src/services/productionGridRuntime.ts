/**
 * Day 57: Portfolio Project #9 – Production-Hardened Grid Runtime & Chaos Suite
 * Unifies Week 9 (Days 53–56) with Week 6 (`NodalLmpStorageSubsystem`),
 * Week 7 (`GridFeedGateway`), and Week 8 (`CrossRuntimeRiskBridge`):
 *  - GridTelemetryRecorder (trace IDs, event-time lag SLOs, bounded histograms)
 *  - GracefulShutdownCoordinator (phased SIGTERM drain & /readyz gating)
 *  - GridChaosDrillRunner (deterministic fault-injection verification)
 *  - GatewaySecurityGuard (ACLs, frame limits, replay/nonce protection)
 *
 * Execution Order:
 *  1. Runtime construction & hook registration (bootstrap)
 *  2. Control-frame authorization & replay verification (ingress guard)
 *  3. Instrumented batch execution (DB -> WS -> columnar IPC + telemetry)
 *  4. Chaos & SLO readiness check (CI / pre-deploy gate)
 *  5. Phased shutdown & final telemetry snapshot (SIGTERM / teardown)
 */

import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import type { NormalizedTick } from "./telemetryRingBuffer.js";
import type { NodalLmpStorageSubsystem } from "./nodalLmpStorageSubsystem.js";
import type { GridFeedGateway } from "./gridFeedGateway.js";
import type { WsClientSocket } from "./wsTickBroadcastHub.js";
import {
    CrossRuntimeRiskBridge,
    type RiskPipelineResult,
} from "./crossRuntimeRiskBridge.js";
import type { BridgeTransportClient } from "./resilientBridgeDispatcher.js";
import { GridTelemetryRecorder } from "./gridTelemetryRecorder.js";
import { GracefulShutdownCoordinator } from "./gracefulShutdownCoordinator.js";
import {
    GridChaosDrillRunner,
    type ChaosSuiteReport,
} from "./gridChaosDrillRunner.js";
import {
    GatewaySecurityGuard,
    type GuardDecision,
    type ReplayCheckInput,
} from "./gatewaySecurityGuard.js";

export interface ProductionRuntimeConfig {
    replicaId: string;
    drainDeadlineMs: number;
    maxEventTimeLagMs: number;
}

export class ProductionGridRuntime {
    public readonly telemetry: GridTelemetryRecorder;
    public readonly shutdown: GracefulShutdownCoordinator;
    public readonly security: GatewaySecurityGuard;
    public readonly chaosRunner: GridChaosDrillRunner;
    public readonly riskBridge: CrossRuntimeRiskBridge;

    private pollerActive = true;

    // [1] Called once during server bootstrap.
    // Why: Wires security, telemetry, chaos drills, shutdown hooks, and the
    //      risk bridge into a single auditable runtime boundary.
    constructor(
        private readonly config: ProductionRuntimeConfig,
        transport: BridgeTransportClient,
        storage?: NodalLmpStorageSubsystem,
        private readonly gateway?: GridFeedGateway
    ) {
        if (!config.replicaId) {
            throw new Error("replicaId must not be empty");
        }
        if (!Number.isFinite(config.drainDeadlineMs) || config.drainDeadlineMs <= 0) {
            throw new Error("drainDeadlineMs must be greater than zero");
        }
        if (!Number.isFinite(config.maxEventTimeLagMs) || config.maxEventTimeLagMs < 0) {
            throw new Error("maxEventTimeLagMs must be non-negative");
        }
        this.telemetry = new GridTelemetryRecorder("ingestion-api", {
            maxEventTimeLagMs: config.maxEventTimeLagMs,
            maxStageP95Ms: 500,
            maxQuarantineRatio: 0.02,
        });
        this.shutdown = new GracefulShutdownCoordinator(config.drainDeadlineMs);
        this.security = new GatewaySecurityGuard();
        this.chaosRunner = new GridChaosDrillRunner();
        this.riskBridge = new CrossRuntimeRiskBridge(
            {
                sourceReplicaId: config.replicaId,
                batchPrefix: "prod-rtm",
                broadcastToGateway: Boolean(gateway),
                dispatchToComputeGrid: true,
            },
            transport,
            storage,
            gateway
        );

        this.registerDefaultShutdownHooks();
    }

    // [2a] Called on WebSocket SUBSCRIBE / RESUME before delegating to `GridFeedGateway`.
    // Why: Fails closed on oversized frames, expired tokens, or unauthorized ISO topics.
    public async handleAuthorizedControlMessage(
        clientId: string,
        socket: WsClientSocket,
        rawJson: string,
        requestedTopics: string[],
        nowEpochMs: number = Date.now()
    ): Promise<GuardDecision> {
        const decision = this.security.authorizeTopics(clientId, rawJson, requestedTopics, nowEpochMs);
        if (!decision.allowed) {
            return decision;
        }
        if (this.gateway) {
            await this.gateway.handleControlMessage(clientId, socket, rawJson, nowEpochMs);
        }
        return decision;
    }

    // [2b] Called on signed replay/bridge requests.
    // Why: Blocks stale timestamps and duplicate nonces across replicas.
    public verifyBridgeReplay(input: ReplayCheckInput): GuardDecision {
        return this.security.verifyReplayWindow(input);
    }

    // [3] Called on every drained `IsoIngestionDaemon` flush batch.
    // Why: Records stage timings, event-time lag, and DLQ quarantines while
    //      executing persistence, gateway fan-out, and columnar bridge dispatch.
    public async processHardenedBatch(
        ticks: NormalizedTick[],
        batchId: string,
        eventTimeLagMs: number = 0
    ): Promise<RiskPipelineResult> {
        const ctx = this.telemetry.createTraceContext(batchId, this.config.replicaId);
        const startedAt = performance.now();

        const result = await this.riskBridge.handleFlushedBatch(ticks, batchId);
        const elapsedMs = performance.now() - startedAt;

        this.telemetry.recordStage(
            ctx,
            "ingest_flush",
            "ok",
            elapsedMs,
            ticks.length,
            result.quarantinedCount,
            eventTimeLagMs
        );
        this.telemetry.recordStage(
            ctx,
            "arrow_bridge",
            result.quarantinedCount > 0 ? "quarantine" : "ok",
            result.bridgeDispatch?.ack.workerComputeMs ?? elapsedMs,
            ticks.length,
            result.quarantinedCount,
            eventTimeLagMs
        );

        return result;
    }

    // [4] Called by CI / release gates or synthetic readiness checks.
    // Why: Combines deterministic chaos drills with live SLO & security audit state.
    public async runReleaseReadinessCheck(): Promise<{
        readyForTraffic: boolean;
        chaos: ChaosSuiteReport;
        slo: ReturnType<GridTelemetryRecorder["evaluateSlos"]>;
        securityAudit: ReturnType<GatewaySecurityGuard["getAuditSummary"]>;
    }> {
        const chaos = await this.chaosRunner.runSuite();
        const slo = this.telemetry.evaluateSlos();
        const securityAudit = this.security.getAuditSummary();

        return {
            readyForTraffic: this.shutdown.isReady() && chaos.allPassed && slo.healthy,
            chaos,
            slo,
            securityAudit,
        };
    }

    // [5] Called on SIGTERM / SIGINT or rolling deploy drain.
    // Why: Executes phased teardown and returns a final telemetry/security snapshot.
    public async shutdownGracefully() {
        const drain = await this.shutdown.drain();
        return {
            drain,
            telemetrySnapshot: this.telemetry.getSnapshot(),
            securityAudit: this.security.getAuditSummary(),
            bridgeMetrics: this.riskBridge.getMetrics(),
        };
    }

    private registerDefaultShutdownHooks(): void {
        this.shutdown.registerHook({
            name: "iso-ingestion-poller",
            phase: "stop_ingress",
            run: () => {
                this.pollerActive = false;
            },
        });
        this.shutdown.registerHook({
            name: "grid-feed-gateway-timers",
            phase: "flush_storage",
            run: () => {
                this.gateway?.stop();
            },
        });
        this.shutdown.registerHook({
            name: "cross-runtime-bridge-credits",
            phase: "drain_bridge",
            run: async () => {
                // Allow microtask/in-flight bridge reports to settle before closing pools.
                await Promise.resolve();
            },
        });
        this.shutdown.registerHook({
            name: "runtime-poller-flag-check",
            phase: "close_resources",
            run: () => {
                if (this.pollerActive) {
                    throw new Error("Poller remained active during close_resources");
                }
            },
        });
    }
}

// Called only when running this file directly as a standalone smoke test.
// Why: Exercises ACL gating, hardened batch processing, chaos suite, and drain.
const isDirectExecution =
    process.argv[1] !== undefined &&
    import.meta.url === pathToFileURL(resolve(process.argv[1])).href;

if (isDirectExecution) {
    (async () => {
        const now = Date.now();
        const mockTransport: BridgeTransportClient = {
            async sendColumnarBatch(batchId: string) {
                return { batchId, acceptedCount: 1, rejectedCount: 0, workerComputeMs: 3.1 };
            },
        };

        const runtime = new ProductionGridRuntime(
            {
                replicaId: "prod-node-1",
                drainDeadlineMs: 5_000,
                maxEventTimeLagMs: 120_000,
            },
            mockTransport
        );

        runtime.security.registerPrincipal({
            clientId: "desk-1",
            desk: "ercot-rtm",
            allowedTopics: ["ERCOT:*"],
            expiresAtEpochMs: now + 3_600_000,
        });

        const sock: WsClientSocket = {
            id: "desk-1",
            bufferedAmount: 0,
            send: () => {},
            close: () => {},
        };

        const auth = await runtime.handleAuthorizedControlMessage(
            "desk-1",
            sock,
            JSON.stringify({ type: "SUBSCRIBE", topics: ["ERCOT:HB_HOUSTON"] }),
            ["ERCOT:HB_HOUSTON"],
            now
        );

        const batchRes = await runtime.processHardenedBatch(
            [
                {
                    key: "ERCOT:1001:2026-12-31T16:00:00.000Z:rev0",
                    iso: "ERCOT",
                    nodeId: "1001",
                    zone: "HB_HOUSTON",
                    timestampUtc: "2026-12-31T16:00:00.000Z",
                    lmp: 64.0,
                    revision: 0,
                },
            ],
            "batch-d57-1",
            15_000
        );

        const readiness = await runtime.runReleaseReadinessCheck();
        const shutdownReport = await runtime.shutdownGracefully();

        console.log("[*] Auth:", auth);
        console.log("[*] Batch result:", batchRes.batchId, "quarantined:", batchRes.quarantinedCount);
        console.log("[*] Release readiness:", readiness.readyForTraffic, "chaos passed:", readiness.chaos.allPassed);
        console.log("[*] Shutdown drain timedOut:", shutdownReport.drain.timedOut);
    })();
}
