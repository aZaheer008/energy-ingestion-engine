/**
 * Day 53: Structured Telemetry, Event-Time Lag SLOs, & Trace Context Propagation
 * Provides bounded-cardinality counters, latency/lag histograms, and trace-context
 * correlation for `IsoIngestionDaemon`, `NodalLmpStorageSubsystem`,
 * `GridFeedGateway`, and `CrossRuntimeRiskBridge`.
 *
 * Execution Order:
 *  1. Recorder construction (bootstrap)
 *  2. Trace context creation (on batch ingress / flush)
 *  3. Stage timing & event-time lag recording (DB, WS, IPC bridge)
 *  4. SLO evaluation (alerting / readiness checks)
 *  5. Snapshot export (Prometheus / OpenTelemetry / log sink)
 */

import { resolve } from "node:path";
import { pathToFileURL } from "node:url";

export type PipelineStage = "ingest_flush" | "timescale_upsert" | "ws_fanout" | "arrow_bridge";
export type TelemetryOutcome = "ok" | "retry" | "quarantine" | "error";

export interface TraceContext {
    traceId: string;
    batchId: string;
    sourceReplicaId: string;
    startedAtMs: number;
}

export interface SloThresholds {
    maxEventTimeLagMs: number;
    maxStageP95Ms: number;
    maxQuarantineRatio: number;
}

export interface StageStats {
    count: number;
    errors: number;
    quarantined: number;
    durationsMs: number[];
}

export class GridTelemetryRecorder {
    private readonly stages = new Map<string, StageStats>();
    private maxObservedLagMs = 0;
    private totalTicksObserved = 0;
    private totalQuarantinedTicks = 0;

    // [1] Called once during service bootstrap.
    // Why: Centralizes SLO budgets so health/alert checks share one source of truth.
    constructor(
        private readonly serviceName: string = "ingestion-api",
        private readonly slo: SloThresholds = {
            maxEventTimeLagMs: 120_000, // 2 minutes for 5-min RTM intervals
            maxStageP95Ms: 500,
            maxQuarantineRatio: 0.02,
        }
    ) {}

    // [2] Called when a batch enters the flush/bridge pipeline.
    // Why: Creates a deterministic correlation handle across DB, WS, and Rust/Python hops.
    public createTraceContext(batchId: string, sourceReplicaId: string): TraceContext {
        const rand = Math.random().toString(16).slice(2, 10);
        return {
            traceId: `tr-${Date.now().toString(16)}-${rand}`,
            batchId,
            sourceReplicaId,
            startedAtMs: Date.now(),
        };
    }

    // [3] Called at the end of each pipeline stage with bounded `iso` + `stage` keys.
    // Why: Records latency samples, quarantine counts, and event-time lag without
    //      high-cardinality node/timestamp labels.
    public recordStage(
        ctx: TraceContext,
        stage: PipelineStage,
        outcome: TelemetryOutcome,
        durationMs: number,
        tickCount: number,
        quarantinedCount: number = 0,
        eventTimeLagMs: number = 0
    ): void {
        void ctx;
        const key = `${stage}:${outcome}`;
        let stats = this.stages.get(key);
        if (!stats) {
            stats = { count: 0, errors: 0, quarantined: 0, durationsMs: [] };
            this.stages.set(key, stats);
        }

        stats.count++;
        if (outcome === "error") stats.errors++;
        stats.quarantined += quarantinedCount;

        // Bound retained samples to prevent unbounded memory growth in long-running daemons.
        if (stats.durationsMs.length >= 1_024) {
            stats.durationsMs.shift();
        }
        stats.durationsMs.push(durationMs);

        if (stage === "ingest_flush") {
            this.totalTicksObserved += tickCount;
        }
        this.totalQuarantinedTicks += quarantinedCount;
        if (eventTimeLagMs > this.maxObservedLagMs) {
            this.maxObservedLagMs = eventTimeLagMs;
        }
    }

    // [4] Called by readiness probes, synthetic monitors, or ops dashboards.
    // Why: Flags lag or quarantine SLO breaches even when HTTP transport is healthy.
    public evaluateSlos(): { healthy: boolean; violations: string[] } {
        const violations: string[] = [];

        if (this.maxObservedLagMs > this.slo.maxEventTimeLagMs) {
            violations.push(
                `EVENT_TIME_LAG_BREACH: ${this.maxObservedLagMs}ms > ${this.slo.maxEventTimeLagMs}ms`
            );
        }

        if (this.totalTicksObserved > 0) {
            const ratio = this.totalQuarantinedTicks / this.totalTicksObserved;
            if (ratio > this.slo.maxQuarantineRatio) {
                violations.push(
                    `QUARANTINE_RATIO_BREACH: ${(ratio * 100).toFixed(2)}% > ${(this.slo.maxQuarantineRatio * 100).toFixed(2)}%`
                );
            }
        }

        for (const [key, stats] of this.stages.entries()) {
            const p95 = this.percentile(stats.durationsMs, 0.95);
            if (p95 > this.slo.maxStageP95Ms) {
                violations.push(`STAGE_P95_BREACH [${key}]: ${p95.toFixed(1)}ms > ${this.slo.maxStageP95Ms}ms`);
            }
        }

        return { healthy: violations.length === 0, violations };
    }

    // [5] Called by /metrics or periodic structured log emitters.
    // Why: Produces a compact JSON snapshot ready for scraping or incident review.
    public getSnapshot() {
        const stageSummaries: Record<
            string,
            { count: number; errors: number; quarantined: number; p50Ms: number; p95Ms: number }
        > = {};

        for (const [key, stats] of this.stages.entries()) {
            stageSummaries[key] = {
                count: stats.count,
                errors: stats.errors,
                quarantined: stats.quarantined,
                p50Ms: Number(this.percentile(stats.durationsMs, 0.5).toFixed(2)),
                p95Ms: Number(this.percentile(stats.durationsMs, 0.95).toFixed(2)),
            };
        }

        return {
            serviceName: this.serviceName,
            totalTicksObserved: this.totalTicksObserved,
            totalQuarantinedTicks: this.totalQuarantinedTicks,
            maxObservedLagMs: this.maxObservedLagMs,
            slo: this.evaluateSlos(),
            stages: stageSummaries,
        };
    }

    private percentile(values: number[], p: number): number {
        if (values.length === 0) return 0;
        const sorted = [...values].sort((a, b) => a - b);
        const idx = Math.min(sorted.length - 1, Math.floor(p * sorted.length));
        return sorted[idx];
    }
}

// Called only when running this file directly as a standalone smoke test.
// Why: Verifies trace creation, stage recording, SLO evaluation, and snapshot output.
const isDirectExecution =
    process.argv[1] !== undefined &&
    import.meta.url === pathToFileURL(resolve(process.argv[1])).href;

if (isDirectExecution) {
    const recorder = new GridTelemetryRecorder("ingestion-api", {
        maxEventTimeLagMs: 60_000,
        maxStageP95Ms: 250,
        maxQuarantineRatio: 0.1,
    });

    const ctx = recorder.createTraceContext("batch-d53-1", "ingest-node-1");
    recorder.recordStage(ctx, "ingest_flush", "ok", 12, 100, 0, 18_000);
    recorder.recordStage(ctx, "timescale_upsert", "ok", 48, 100, 0, 18_000);
    recorder.recordStage(ctx, "arrow_bridge", "quarantine", 91, 100, 2, 18_000);

    console.log("[*] Telemetry snapshot:", JSON.stringify(recorder.getSnapshot(), null, 2));
}
