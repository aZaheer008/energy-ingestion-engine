/**
 * Day 35: Telemetry Observability, Watermarks, & Dead-Letter Replay Queues
 * Tracks event-time lag, isolates malformed/exhausted RTM records in a bounded DLQ,
 * and supports controlled idempotent replay.
 */

import { resolve } from "node:path";
import { pathToFileURL } from "node:url";

export interface DlqEntry {
    id: string;
    receivedAtUtc: string;
    reason: "SCHEMA_INVALID" | "RETRY_EXHAUSTED" | "CIRCUIT_OPEN";
    payload: unknown;
    attempts: number;
}

export interface PipelineHealthSnapshot {
    capturedAtUtc: string;
    maxEventLagMs: number;
    ingestedCount: number;
    duplicateCount: number;
    dlqSize: number;
    dlqDroppedOverflow: number;
}

export class BoundedDeadLetterQueue {
    private readonly entries: DlqEntry[] = [];
    // Tracks how many quarantined records were evicted so operators know if audit data was lost.
    public droppedOverflow = 0;

    // Called once at daemon startup to cap DLQ memory usage (prevents OOM during ISO outages).
    constructor(private readonly maxEntries: number = 500) {}

    // Called on the error/quarantine path when a payload fails schema validation,
    // exhausts retries, or cannot be sent because the circuit breaker is OPEN.
    // Why: Isolates "poison pill" records so they don't block the hot ring buffer or stall drains.
    public record(entry: DlqEntry): boolean {
        if (this.entries.length >= this.maxEntries) {
            this.entries.shift(); // Drop oldest entry to enforce a hard memory ceiling.
            this.droppedOverflow++;
        }
        this.entries.push(entry);
        return true;
    }

    // Called by an admin/health endpoint or CLI inspection tool (not on the hot ingest path).
    // Why: Lets engineers inspect sample failed payloads and error reasons without mutating the queue.
    public peek(limit = 50): DlqEntry[] {
        return this.entries.slice(0, limit);
    }

    // Called by a background recovery job, operator trigger, or after a circuit breaker closes.
    // Why: Re-processes quarantined records in bounded batches with attempt tracking so recovery
    // doesn't flood downstream sinks or lose entries that still fail.
    public async replay(
        limit: number,
        handler: (entry: DlqEntry) => Promise<boolean>
    ): Promise<{ replayed: number; failed: number }> {
        const batch = this.entries.splice(0, limit);
        let replayed = 0;
        let failed = 0;

        for (const entry of batch) {
            try {
                const ok = await handler(entry);
                if (ok) {
                    replayed++;
                } else {
                    failed++;
                    // Re-quarantine with incremented attempts so backoff/alerting can inspect it.
                    this.record({ ...entry, attempts: entry.attempts + 1 });
                }
            } catch {
                failed++;
                this.record({ ...entry, attempts: entry.attempts + 1 });
            }
        }

        return { replayed, failed };
    }

    // Called during metrics collection or snapshot creation.
    // Why: Exposes current quarantine depth for alerting and backpressure dashboards.
    public size(): number {
        return this.entries.length;
    }
}

export class RtmObservabilityTracker {
    private ingestedCount = 0;
    private duplicateCount = 0;
    private maxEventLagMs = 0;

    // Called once when wiring the ingestion daemon (reusing or creating its bounded DLQ).
    constructor(public readonly dlq: BoundedDeadLetterQueue = new BoundedDeadLetterQueue()) {}

    // Called immediately after a tick passes validation and deduplication (or drains to the sink).
    // Why: Computes event-time lag (now - interval timestamp) so stale feeds are caught even if
    // HTTP health checks still return 200 OK.
    public recordIngested(eventTimestampUtc: string, nowMs: number = Date.now()): void {
        this.ingestedCount++;
        const eventMs = Date.parse(eventTimestampUtc);
        if (!Number.isNaN(eventMs)) {
            const lag = Math.max(0, nowMs - eventMs);
            if (lag > this.maxEventLagMs) {
                this.maxEventLagMs = lag;
            }
        }
    }

    // Called when the deduplicator rejects a replayed/duplicate `(iso, nodeId, timestampUtc, revision)` tick.
    // Why: Distinguishes healthy idempotent replay suppression from real ingestion drops.
    public recordDuplicate(): void {
        this.duplicateCount++;
    }

    // Called periodically by a metrics exporter, /healthz/metrics route, or shutdown logger.
    // Why: Produces an immutable point-in-time view of throughput, lag, and DLQ pressure.
    public snapshot(nowMs: number = Date.now()): PipelineHealthSnapshot {
        return {
            capturedAtUtc: new Date(nowMs).toISOString(),
            maxEventLagMs: this.maxEventLagMs,
            ingestedCount: this.ingestedCount,
            duplicateCount: this.duplicateCount,
            dlqSize: this.dlq.size(),
            dlqDroppedOverflow: this.dlq.droppedOverflow,
        };
    }
}

// Called only when running this file directly via Node/ts-node (not when imported by the daemon).
// Why: Provides a self-contained smoke test for lag tracking, DLQ quarantine, and replay behavior.
const isDirectExecution =
    process.argv[1] !== undefined &&
    import.meta.url === pathToFileURL(resolve(process.argv[1])).href;

if (isDirectExecution) {
    (async () => {
        const monitor = new RtmObservabilityTracker(new BoundedDeadLetterQueue(10));
        const now = Date.now();

        monitor.recordIngested(new Date(now - 12_000).toISOString(), now);
        monitor.recordDuplicate();

        monitor.dlq.record({
            id: "dlq-1",
            receivedAtUtc: new Date(now).toISOString(),
            reason: "SCHEMA_INVALID",
            payload: { nodeId: "1002", lmp: "NaN" },
            attempts: 1,
        });

        console.log("[*] Health snapshot:", monitor.snapshot(now));

        const replayResult = await monitor.dlq.replay(5, async (entry) => {
            console.log("[*] Replaying DLQ entry:", entry.id);
            return entry.reason !== "SCHEMA_INVALID";
        });
        console.log("[+] DLQ replay summary:", replayResult, "Remaining DLQ:", monitor.dlq.size());
    })();
}
