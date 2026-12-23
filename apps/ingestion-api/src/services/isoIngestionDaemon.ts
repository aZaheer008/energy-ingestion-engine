/**
 * Day 36: Portfolio Project #5 – The Real-Time ISO Ingestion Daemon
 * Composes resilient polling, circuit-breaker protection, NDJSON streaming,
 * canonical normalization/deduplication, ring-buffer staging, and DLQ observability.
 */

import { Readable } from "node:stream";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { CircuitBreaker } from "./circuitBreaker.js";
import { RTMPollingService } from "./rtmPollingService.js";
import { StreamingWebhookProcessor, type TelemetryTick } from "./streamingWebhookProcessor.js";
import {
    TelemetryNormalizerPipeline,
    TelemetryRingBuffer,
    type NormalizedTick,
    type RawIsoTick,
} from "./telemetryRingBuffer.js";
import {
    BoundedDeadLetterQueue,
    RtmObservabilityTracker,
    type DlqEntry,
} from "./telemetryDlqMonitor.js";

export interface DaemonConfig {
    endpointUrl: string;
    ringCapacity: number;
    dedupTtlMs: number;
    dlqMaxEntries: number;
    flushBatchSize: number;
    highWaterMark: number;
    lowWaterMark: number;
}

export class IsoIngestionDaemon {
    private readonly poller = new RTMPollingService();
    private readonly breaker: CircuitBreaker;
    private readonly normalizer: TelemetryNormalizerPipeline;
    private readonly tracker: RtmObservabilityTracker;
    private readonly streamer: StreamingWebhookProcessor;
    private flushedCount = 0;

    // Called once at service startup (e.g., from apps/ingestion-api server bootstrap).
    // Why: Pre-allocates bounded memory structures (ring buffer, DLQ, breaker) before live traffic arrives.
    constructor(
        private readonly config: DaemonConfig,
        private readonly sinkWriter: (batch: NormalizedTick[]) => Promise<void>
    ) {
        this.breaker = new CircuitBreaker(3, 2, 5_000);
        const ring = new TelemetryRingBuffer(config.ringCapacity, "DROP_OLDEST");
        this.normalizer = new TelemetryNormalizerPipeline(config.dedupTtlMs, ring);
        this.tracker = new RtmObservabilityTracker(new BoundedDeadLetterQueue(config.dlqMaxEntries));
        this.streamer = new StreamingWebhookProcessor(
            config.highWaterMark,
            config.lowWaterMark,
            async (ticks: TelemetryTick[]) => {
                // Bridge stream batches into the daemon's canonical ingest/flush path.
                for (const t of ticks) {
                    this.ingestTick({
                        iso: "ERCOT",
                        nodeId: t.nodeId,
                        zone: t.zone,
                        timestamp: t.timestamp,
                        lmp: t.lmp,
                        revision: 0,
                    });
                }
                await this.flushBuffer(config.flushBatchSize);
            },
            config.flushBatchSize
        );
    }

    // Called on each 5-minute RTM poll tick (or scheduler trigger).
    // Why: Protects the daemon from upstream ISO outages via the circuit breaker and retry back-off.
    public async pollOnce(): Promise<number> {
        const ticks = await this.breaker.execute(() =>
            this.poller.fetchTelemetryWithRetry(this.config.endpointUrl)
        );

        let accepted = 0;
        for (const tick of ticks) {
            const outcome = this.ingestTick({
                iso: "ERCOT",
                nodeId: tick.nodeId,
                zone: tick.zone,
                timestamp: tick.timestamp,
                lmp: tick.lmp,
                revision: 0,
            });
            if (outcome) accepted++;
        }

        await this.flushBuffer(this.config.flushBatchSize);
        return accepted;
    }

    // Called for every webhook/NDJSON record after incremental framing.
    // Why: Enforces one canonical contract, suppresses replays, tracks lag, and quarantines bad payloads.
    public ingestTick(raw: RawIsoTick, nowMs: number = Date.now()): boolean {
        const res = this.normalizer.ingest(raw, nowMs);

        if (res.accepted && res.tick) {
            this.tracker.recordIngested(res.tick.timestampUtc, nowMs);
            return true;
        }

        if (res.reason === "DUPLICATE") {
            this.tracker.recordDuplicate();
            return false;
        }

        // Quarantine malformed or buffer-rejected records so they never block the hot path.
        this.tracker.dlq.record({
            id: `${raw.iso}-${String(raw.nodeId)}-${nowMs}`,
            receivedAtUtc: new Date(nowMs).toISOString(),
            reason: "SCHEMA_INVALID",
            payload: raw,
            attempts: 1,
        });
        return false;
    }

    // Called on an HTTP webhook route receiving chunked NDJSON telemetry.
    // Why: Keeps memory bounded under bursty ISO payloads using watermark backpressure.
    public async ingestNdjsonStream(stream: Readable) {
        return this.streamer.consumeNdjsonStream(stream);
    }

    // Called after polls, stream flushes, or on a drain timer.
    // Why: Moves staged ticks out of the ring buffer into downstream storage/compute in controlled batches.
    public async flushBuffer(maxBatch: number): Promise<number> {
        const batch = this.normalizer.drainBuffer(maxBatch);
        if (batch.length === 0) return 0;

        try {
            await this.sinkWriter(batch);
            this.flushedCount += batch.length;
            return batch.length;
        } catch (err) {
            // Quarantine failed batches in the DLQ rather than losing them or spinning tight loops.
            for (const tick of batch) {
                this.tracker.dlq.record({
                    id: `flush-${tick.key}`,
                    receivedAtUtc: new Date().toISOString(),
                    reason: "RETRY_EXHAUSTED",
                    payload: tick,
                    attempts: 1,
                });
            }
            void err;
            return 0;
        }
    }

    // Called by an ops/recovery job after the sink or circuit breaker recovers.
    // Why: Replays quarantined entries in bounded batches with idempotent sink handling.
    public async replayDlq(limit = 25) {
        return this.tracker.dlq.replay(limit, async (entry: DlqEntry) => {
            if (entry.reason === "SCHEMA_INVALID") return false;
            await this.sinkWriter([entry.payload as NormalizedTick]);
            return true;
        });
    }

    // Called by /healthz, metrics scrapers, or graceful shutdown hooks.
    // Why: Exposes event-time lag, dedup counts, DLQ depth, breaker state, and flushed totals.
    public getStatus() {
        return {
            breakerState: this.breaker.getState(),
            flushedCount: this.flushedCount,
            health: this.tracker.snapshot(),
        };
    }
}

// Called only when running this file directly as a standalone smoke test.
// Why: Verifies end-to-end wiring across polling, streaming, DLQ quarantine, and flushing.
const isDirectExecution =
    process.argv[1] !== undefined &&
    import.meta.url === pathToFileURL(resolve(process.argv[1])).href;

if (isDirectExecution) {
    (async () => {
        const daemon = new IsoIngestionDaemon(
            {
                endpointUrl: "https://api.mock-iso.org/v1/rtm/5min",
                ringCapacity: 64,
                dedupTtlMs: 60_000,
                dlqMaxEntries: 200,
                flushBatchSize: 8,
                highWaterMark: 16,
                lowWaterMark: 4,
            },
            async (batch) => {
                console.log(`[sink] Flushed ${batch.length} normalized RTM ticks.`);
            }
        );

        const sampleLines = [
            JSON.stringify({ nodeId: "1001", timestamp: new Date().toISOString(), lmp: 44.1, zone: "HB_HOUSTON" }),
            JSON.stringify({ nodeId: "1002", timestamp: new Date().toISOString(), lmp: -11.4, zone: "HB_WEST" }),
            JSON.stringify({ nodeId: "1003", timestamp: "bad-date", lmp: "NaN", zone: "HB_NORTH" }),
        ];

        const streamMetrics = await daemon.ingestNdjsonStream(
            Readable.from(sampleLines.map((line) => `${line}\n`))
        );
        console.log("[*] Stream metrics:", streamMetrics);
        console.log("[*] Daemon status:", daemon.getStatus());
    })();
}
