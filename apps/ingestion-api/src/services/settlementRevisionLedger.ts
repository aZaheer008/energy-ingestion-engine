/**
 * Day 59: ISO Settlement Revisions, Late-Arriving Corrections, & Append-Only Ledger Deltas
 * Tracks immutable `(iso, nodeId, timestampUtc, revision)` entries, computes
 * signed settlement deltas against the prior effective revision, and separates
 * late backfills from live ingestion lag.
 *
 * Execution Order:
 *  1. Ledger construction (storage / settlement bootstrap)
 *  2. Revision ingest & supersede check (on daemon flush / ISO backfill)
 *  3. Append-only delta emission (when revision advances or price changes)
 *  4. Effective point query (cockpit / risk snapshot reads)
 *  5. Audit trail & backfill metrics (reconciliation / ops export)
 */

import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import type { NormalizedTick } from "./telemetryRingBuffer.js";

export interface SettlementLedgerEntry {
    entryId: string;
    iso: NormalizedTick["iso"];
    nodeId: string;
    zone: string;
    timestampUtc: string;
    revision: number;
    lmp: number;
    priorEffectiveLmp: number | null;
    deltaLmp: number;
    isLateCorrection: boolean;
    recordedAtUtc: string;
}

export interface RevisionIngestReport {
    accepted: number;
    superseded: number;
    ignoredStale: number;
    emittedDeltas: SettlementLedgerEntry[];
}

export class SettlementRevisionLedger {
    private readonly effectiveByInterval = new Map<string, SettlementLedgerEntry>();
    private readonly ledger: SettlementLedgerEntry[] = [];
    private staleIgnoredCount = 0;
    private lateCorrectionCount = 0;

    // [1] Called once when initializing settlement reconciliation alongside storage.
    // Why: Keeps effective interval state and append-only audit history in sync.
    constructor(private readonly lateThresholdMs: number = 300_000) {}

    // [2] Called on every batch from `IsoIngestionDaemon` or historical ISO backfills.
    // Why: Enforces monotonic revision promotion while discarding out-of-order stale revs.
    public ingestRevisions(
        ticks: NormalizedTick[],
        nowEpochMs: number = Date.now()
    ): RevisionIngestReport {
        let accepted = 0;
        let superseded = 0;
        let ignoredStale = 0;
        const emittedDeltas: SettlementLedgerEntry[] = [];

        for (const tick of ticks) {
            const intervalKey = `${tick.iso}:${tick.nodeId}:${tick.timestampUtc}`;
            const current = this.effectiveByInterval.get(intervalKey);

            if (current && tick.revision < current.revision) {
                ignoredStale++;
                this.staleIgnoredCount++;
                continue;
            }

            if (current && tick.revision === current.revision && current.lmp === tick.lmp) {
                ignoredStale++;
                this.staleIgnoredCount++;
                continue;
            }

            const tickMs = Date.parse(tick.timestampUtc);
            const isLateCorrection =
                !Number.isNaN(tickMs) && nowEpochMs - tickMs > this.lateThresholdMs;

            if (isLateCorrection && current) {
                this.lateCorrectionCount++;
            }

            const priorEffectiveLmp = current ? current.lmp : null;
            const deltaLmp =
                priorEffectiveLmp === null
                    ? 0
                    : Number((tick.lmp - priorEffectiveLmp).toFixed(6));

            const entry: SettlementLedgerEntry = {
                entryId: `${intervalKey}:rev${tick.revision}:${nowEpochMs}`,
                iso: tick.iso,
                nodeId: tick.nodeId,
                zone: tick.zone,
                timestampUtc: tick.timestampUtc,
                revision: tick.revision,
                lmp: tick.lmp,
                priorEffectiveLmp,
                deltaLmp,
                isLateCorrection,
                recordedAtUtc: new Date(nowEpochMs).toISOString(),
            };

            if (current) {
                superseded++;
            }

            // [3] Append-only ledger record + effective pointer promotion.
            this.ledger.push(entry);
            this.effectiveByInterval.set(intervalKey, entry);
            emittedDeltas.push(entry);
            accepted++;
        }

        return { accepted, superseded, ignoredStale, emittedDeltas };
    }

    // [4] Called by risk engines or cockpit snapshots needing the current effective tick.
    // Why: Returns the latest non-superseded revision without scanning the full ledger.
    public getEffectiveTick(
        iso: NormalizedTick["iso"],
        nodeId: string,
        timestampUtc: string
    ): SettlementLedgerEntry | undefined {
        return this.effectiveByInterval.get(`${iso}:${nodeId}:${timestampUtc}`);
    }

    // [5] Called by finance/compliance exports or dispute investigations.
    // Why: Exposes immutable revision history and late-correction counts.
    public getAuditSnapshot() {
        return {
            effectiveIntervals: this.effectiveByInterval.size,
            totalLedgerEntries: this.ledger.length,
            staleIgnoredCount: this.staleIgnoredCount,
            lateCorrectionCount: this.lateCorrectionCount,
            entries: [...this.ledger],
        };
    }
}

// Called only when running this file directly as a standalone smoke test.
// Why: Verifies rev0 -> rev1 delta emission, stale rev0 rejection, and audit trail.
const isDirectExecution =
    process.argv[1] !== undefined &&
    import.meta.url === pathToFileURL(resolve(process.argv[1])).href;

if (isDirectExecution) {
    const ledger = new SettlementRevisionLedger(60_000);
    const t0 = 1_767_310_000_000;
    const intervalIso = new Date(t0 - 180_000).toISOString();

    const base: NormalizedTick = {
        key: `ERCOT:1001:${intervalIso}:rev0`,
        iso: "ERCOT",
        nodeId: "1001",
        zone: "HB_HOUSTON",
        timestampUtc: intervalIso,
        lmp: 52.0,
        revision: 0,
    };

    console.log("[*] Initial rev0:", ledger.ingestRevisions([base], t0));
    console.log(
        "[*] Settlement rev1 (-18 delta):",
        ledger.ingestRevisions([{ ...base, revision: 1, lmp: 34.0 }], t0 + 10_000)
    );
    console.log(
        "[*] Stale rev0 ignored:",
        ledger.ingestRevisions([{ ...base, revision: 0, lmp: 15.0 }], t0 + 20_000)
    );
    console.log(
        "[*] Stale rev0 ignored:",
        ledger.ingestRevisions([{ ...base, revision: 2, lmp: 22.0 }], t0 + 30_000)
    );
    console.log("[*] Effective tick:", ledger.getEffectiveTick("ERCOT", "1001", intervalIso));
}
