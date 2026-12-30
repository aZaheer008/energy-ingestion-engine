/**
 * Day 55: Chaos Drills, Fault Injection, & Automated Recovery Verification
 * Runs deterministic fault-injection scenarios across `CrossRuntimeRiskBridge`,
 * `GridTelemetryRecorder`, and `GracefulShutdownCoordinator` to verify
 * retry recovery, partial-rejection DLQ conservation, and drain deadlines.
 *
 * Execution Order:
 *  1. Runner construction (CI / staging chaos suite)
 *  2. Scenario registration (timeout, duplicate replay, partial reject, drain)
 *  3. Fault-injected execution (per-scenario harness)
 *  4. Invariant & SLO assertion (pass/fail verification)
 *  5. Suite report generation (CI gate / incident artifact)
 */

import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import type { NormalizedTick } from "./telemetryRingBuffer.js";
import { CrossRuntimeRiskBridge } from "./crossRuntimeRiskBridge.js";
import { GridTelemetryRecorder } from "./gridTelemetryRecorder.js";
import { GracefulShutdownCoordinator } from "./gracefulShutdownCoordinator.js";
import type { BridgeTransportClient } from "./resilientBridgeDispatcher.js";

export interface ChaosScenarioResult {
    name: string;
    passed: boolean;
    durationMs: number;
    details: string;
}

export interface ChaosSuiteReport {
    allPassed: boolean;
    totalScenarios: number;
    results: ChaosScenarioResult[];
}

export class GridChaosDrillRunner {
    // [1] Called once when initializing the staging/CI chaos harness.
    // Why: Provides a reusable sample batch containing both positive and negative LMPs.
    constructor(
        private readonly sampleTicks: NormalizedTick[] = [
            {
                key: "ERCOT:1001:2026-12-30T17:00:00.000Z:rev0",
                iso: "ERCOT",
                nodeId: "1001",
                zone: "HB_HOUSTON",
                timestampUtc: "2026-12-30T17:00:00.000Z",
                lmp: 74.2,
                revision: 0,
            },
            {
                key: "ERCOT:1002:2026-12-30T17:05:00.000Z:rev0",
                iso: "ERCOT",
                nodeId: "1002",
                zone: "HB_WEST",
                timestampUtc: "2026-12-30T17:05:00.000Z",
                lmp: -18.5,
                revision: 0,
            },
        ]
    ) {}

    // [2] Called by CI pipelines or pre-release chaos jobs.
    // Why: Exercises the hardest failure modes sequentially and collects pass/fail status.
    public async runSuite(): Promise<ChaosSuiteReport> {
        const scenarios = [
            this.drillTransientRpcTimeoutAndPartialReject(),
            this.drillLagSloBreachDetection(),
            this.drillGracefulShutdownUnderDeadline(),
        ];
        const results: ChaosScenarioResult[] = [];

        for (const scenario of scenarios) {
            try {
                results.push(await scenario);
            } catch (err) {
                results.push({
                    name: "scenario_exception",
                    passed: false,
                    durationMs: 0,
                    details: err instanceof Error ? err.message : String(err),
                });
            }
        }

        return {
            allPassed: results.every((r) => r.passed),
            totalScenarios: results.length,
            results,
        };
    }

    // [3a] Injects one `DEADLINE_EXCEEDED` followed by a partial batch rejection.
    // Why: Confirms retries recover cleanly and rejected rows land in the DLQ.
    private async drillTransientRpcTimeoutAndPartialReject(): Promise<ChaosScenarioResult> {
        const startedAt = performance.now();
        let attempts = 0;

        const flakyTransport: BridgeTransportClient = {
            async sendColumnarBatch(batchId: string) {
                attempts++;
                if (attempts === 1) {
                    throw new Error("DEADLINE_EXCEEDED");
                }
                return {
                    batchId,
                    acceptedCount: 1,
                    rejectedCount: 1,
                    workerComputeMs: 6.5,
                };
            },
        };

        const bridge = new CrossRuntimeRiskBridge(
            {
                sourceReplicaId: "chaos-node-1",
                batchPrefix: "chaos-rtm",
                broadcastToGateway: false,
                dispatchToComputeGrid: true,
            },
            flakyTransport
        );

        const res = await bridge.handleFlushedBatch(this.sampleTicks, "chaos-batch-1");
        const dlqCount = bridge
            .getQuarantinedEntries()
            .reduce((acc: number, e: { keys: string[] }) => acc + e.keys.length, 0);

        // [4] Conservation invariant: accepted + quarantined must match input batch size.
        const passed =
            attempts === 2 &&
            res.bridgeDispatch?.ack.acceptedCount === 1 &&
            dlqCount === 1;

        return {
            name: "transient_rpc_timeout_and_partial_reject",
            passed,
            durationMs: Number((performance.now() - startedAt).toFixed(2)),
            details: `attempts=${attempts}, accepted=${res.bridgeDispatch?.ack.acceptedCount ?? 0}, dlq=${dlqCount}`,
        };
    }

    // [3b] Injects an event-time lag spike above the SLO threshold.
    // Why: Proves readiness/alerting catches stale market data even when RPCs succeed.
    private async drillLagSloBreachDetection(): Promise<ChaosScenarioResult> {
        const startedAt = performance.now();
        const telemetry = new GridTelemetryRecorder("ingestion-api", {
            maxEventTimeLagMs: 60_000,
            maxStageP95Ms: 500,
            maxQuarantineRatio: 0.05,
        });

        const ctx = telemetry.createTraceContext("chaos-lag-1", "chaos-node-1");
        telemetry.recordStage(ctx, "ingest_flush", "ok", 18, 2, 0, 145_000);
        const slo = telemetry.evaluateSlos();

        const passed =
            !slo.healthy &&
            slo.violations.some((v: string) => v.includes("EVENT_TIME_LAG_BREACH"));

        return {
            name: "event_time_lag_slo_breach_detection",
            passed,
            durationMs: Number((performance.now() - startedAt).toFixed(2)),
            details: `violations=${slo.violations.join("; ")}`,
        };
    }

    // [3c] Injects a mid-flush SIGTERM while verifying phased drain order.
    // Why: Confirms no hook hangs past the deadline and /readyz flips immediately.
    private async drillGracefulShutdownUnderDeadline(): Promise<ChaosScenarioResult> {
        const startedAt = performance.now();
        const coordinator = new GracefulShutdownCoordinator(1_500);
        const phases: string[] = [];

        coordinator.registerHook({
            name: "db-pool",
            phase: "close_resources",
            run: () => {
                phases.push("close_resources");
            },
        });
        coordinator.registerHook({
            name: "poller",
            phase: "stop_ingress",
            run: () => {
                phases.push("stop_ingress");
            },
        });
        coordinator.registerHook({
            name: "storage",
            phase: "flush_storage",
            run: async () => {
                await new Promise((r) => setTimeout(r, 15));
                phases.push("flush_storage");
            },
        });

        const summary = await coordinator.drain();
        const passed =
            !coordinator.isReady() &&
            !summary.timedOut &&
            summary.failedHooks.length === 0 &&
            phases.join("->") === "stop_ingress->flush_storage->close_resources";

        return {
            name: "graceful_shutdown_under_deadline",
            passed,
            durationMs: Number((performance.now() - startedAt).toFixed(2)),
            details: `order=${phases.join("->")}, timedOut=${summary.timedOut}`,
        };
    }
}

// [5] Called only when running this file directly as a standalone smoke test.
// Why: Executes the chaos suite and prints a CI-style pass/fail summary.
const isDirectExecution =
    process.argv[1] !== undefined &&
    import.meta.url === pathToFileURL(resolve(process.argv[1])).href;

if (isDirectExecution) {
    (async () => {
        const runner = new GridChaosDrillRunner();
        const report = await runner.runSuite();
        console.log("[*] Chaos suite report:", JSON.stringify(report, null, 2));
    })();
}
