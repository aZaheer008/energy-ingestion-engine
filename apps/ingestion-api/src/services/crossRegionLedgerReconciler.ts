/**
 * Day 60: Cross-Region Ledger Reconciliation, Checksums, & Drift Detection
 * Computes order-invariant bucket digests over effective settlement revisions,
 * detects cross-region drift (missing rows, stale revisions, LMP mismatches),
 * and produces a targeted repair plan for `SettlementRevisionLedger`.
 *
 * Execution Order:
 *  1. Reconciler construction (audit / sync worker startup)
 *  2. Bucket digest computation (per region / time window)
 *  3. Cross-region digest comparison (drift isolation)
 *  4. Row-level mismatch classification (repair plan generation)
 *  5. Reconciliation report emission (ops / compliance artifact)
 */

import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import type { SettlementLedgerEntry } from "./settlementRevisionLedger.js";

export type DriftKind =
    | "MISSING_IN_TARGET"
    | "EXTRA_IN_TARGET"
    | "REVISION_MISMATCH"
    | "ZONE_MISMATCH"
    | "LMP_MISMATCH";

export interface BucketDigest {
    bucketKey: string; // e.g. "ERCOT:HB_HOUSTON:2026-12-31T16"
    entryCount: number;
    xorAccumulator: number;
    sumLmpRounded: number;
}

export interface DriftFinding {
    intervalKey: string;
    bucketKey: string;
    kind: DriftKind;
    sourceEntry?: SettlementLedgerEntry;
    targetEntry?: SettlementLedgerEntry;
}

export interface ReconciliationReport {
    sourceRegion: string;
    targetRegion: string;
    matchedBuckets: number;
    driftedBuckets: number;
    findings: DriftFinding[];
    isInSync: boolean;
}

export class CrossRegionLedgerReconciler {
    // [1] Called once when bootstrapping a reconciliation job or scheduled verifier.
    // Why: Fixes bucket granularity (e.g., ISO-hour) so regions compute identical keys.
    constructor(private readonly bucketPrecision: "hour" | "day" = "hour") {}

    // [2] Called on each region's effective ledger map before cross-region comparison.
    // Why: Produces order-invariant bucket summaries for fast O(buckets) drift screening.
    public computeBucketDigests(
        entries: Iterable<SettlementLedgerEntry>
    ): Map<string, BucketDigest> {
        const buckets = new Map<string, BucketDigest>();

        for (const entry of entries) {
            const bucketKey = this.toBucketKey(entry);
            let digest = buckets.get(bucketKey);
            if (!digest) {
                digest = {
                    bucketKey,
                    entryCount: 0,
                    xorAccumulator: 0,
                    sumLmpRounded: 0,
                };
                buckets.set(bucketKey, digest);
            }

            const fingerprint = `${entry.iso}|${entry.nodeId}|${entry.timestampUtc}|rev${entry.revision}|${entry.lmp.toFixed(6)}`;
            digest.entryCount++;
            digest.xorAccumulator = (digest.xorAccumulator ^ this.fnv1a32(fingerprint)) >>> 0;
            // Sum integer micro-units so row order cannot change floating-point addition.
            digest.sumLmpRounded += Math.round(entry.lmp * 1_000_000);
        }

        return buckets;
    }

    // [3] Called by the reconciliation runner to compare source vs. target regions.
    // Why: Isolates only drifted buckets and inspects rows inside those windows.
    public reconcile(
        sourceRegion: string,
        sourceEntries: SettlementLedgerEntry[],
        targetRegion: string,
        targetEntries: SettlementLedgerEntry[]
    ): ReconciliationReport {
        const sourceByInterval = this.indexByInterval(sourceEntries);
        const targetByInterval = this.indexByInterval(targetEntries);

        const sourceBuckets = this.computeBucketDigests(sourceEntries);
        const targetBuckets = this.computeBucketDigests(targetEntries);

        const allBucketKeys = new Set<string>([
            ...sourceBuckets.keys(),
            ...targetBuckets.keys(),
        ]);

        let matchedBuckets = 0;
        let driftedBuckets = 0;
        const driftedBucketKeys = new Set<string>();

        for (const bucketKey of allBucketKeys) {
            const s = sourceBuckets.get(bucketKey);
            const t = targetBuckets.get(bucketKey);

            if (
                s &&
                t &&
                s.entryCount === t.entryCount &&
                s.xorAccumulator === t.xorAccumulator &&
                s.sumLmpRounded === t.sumLmpRounded
            ) {
                matchedBuckets++;
            } else {
                driftedBuckets++;
                driftedBucketKeys.add(bucketKey);
            }
        }

        // [4] Drill into row-level keys strictly inside drifted buckets.
        const findings: DriftFinding[] = [];
        const candidateKeys = new Set<string>([
            ...sourceByInterval.keys(),
            ...targetByInterval.keys(),
        ]);

        for (const intervalKey of candidateKeys) {
            const sEntry = sourceByInterval.get(intervalKey);
            const tEntry = targetByInterval.get(intervalKey);
            const representative = sEntry ?? tEntry;
            if (!representative) continue;

            const bucketKey = this.toBucketKey(representative);
            if (!driftedBucketKeys.has(bucketKey)) continue;

            if (sEntry && !tEntry) {
                findings.push({ intervalKey, bucketKey, kind: "MISSING_IN_TARGET", sourceEntry: sEntry });
            } else if (!sEntry && tEntry) {
                findings.push({ intervalKey, bucketKey, kind: "EXTRA_IN_TARGET", targetEntry: tEntry });
            } else if (sEntry && tEntry) {
                if (sEntry.revision !== tEntry.revision) {
                    findings.push({
                        intervalKey,
                        bucketKey,
                        kind: "REVISION_MISMATCH",
                        sourceEntry: sEntry,
                        targetEntry: tEntry,
                    });
                } else if (sEntry.zone !== tEntry.zone) {
                    findings.push({
                        intervalKey,
                        bucketKey,
                        kind: "ZONE_MISMATCH",
                        sourceEntry: sEntry,
                        targetEntry: tEntry,
                    });
                } else if (sEntry.lmp !== tEntry.lmp) {
                    findings.push({
                        intervalKey,
                        bucketKey,
                        kind: "LMP_MISMATCH",
                        sourceEntry: sEntry,
                        targetEntry: tEntry,
                    });
                }
            }
        }

        // [5] Structured report for repair workers, alerts, and audit logs.
        return {
            sourceRegion,
            targetRegion,
            matchedBuckets,
            driftedBuckets,
            findings,
            isInSync: driftedBuckets === 0 && findings.length === 0,
        };
    }

    private indexByInterval(entries: SettlementLedgerEntry[]): Map<string, SettlementLedgerEntry> {
        const map = new Map<string, SettlementLedgerEntry>();
        for (const entry of entries) {
            map.set(`${entry.iso}:${entry.nodeId}:${entry.timestampUtc}`, entry);
        }
        return map;
    }

    private toBucketKey(entry: SettlementLedgerEntry): string {
        const sliceLen = this.bucketPrecision === "day" ? 10 : 13; // YYYY-MM-DD or YYYY-MM-DDTHH
        return `${entry.iso}:${entry.zone}:${entry.timestampUtc.slice(0, sliceLen)}`;
    }

    private fnv1a32(input: string): number {
        let hash = 0x811c9dc5;
        for (let i = 0; i < input.length; i++) {
            hash ^= input.charCodeAt(i);
            hash = Math.imul(hash, 0x01000193);
        }
        return hash >>> 0;
    }
}

// Called only when running this file directly as a standalone smoke test.
// Why: Verifies bucket matching for identical rows and drift classification for mismatches.
const isDirectExecution =
    process.argv[1] !== undefined &&
    import.meta.url === pathToFileURL(resolve(process.argv[1])).href;

if (isDirectExecution) {
    const reconciler = new CrossRegionLedgerReconciler("hour");
    const ts = "2026-12-31T16:00:00.000Z";

    const eastEntries: SettlementLedgerEntry[] = [
        {
            entryId: "e1",
            iso: "ERCOT",
            nodeId: "1001",
            zone: "HB_HOUSTON",
            timestampUtc: ts,
            revision: 1,
            lmp: 62.5,
            priorEffectiveLmp: 50.0,
            deltaLmp: 12.5,
            isLateCorrection: false,
            recordedAtUtc: ts,
        },
        {
            entryId: "e2",
            iso: "ERCOT",
            nodeId: "1002",
            zone: "HB_WEST",
            timestampUtc: ts,
            revision: 0,
            lmp: -10.0,
            priorEffectiveLmp: null,
            deltaLmp: 0,
            isLateCorrection: false,
            recordedAtUtc: ts,
        },
    ];

    const westEntries: SettlementLedgerEntry[] = [
        eastEntries[0],
        { ...eastEntries[1], lmp: -14.5 }, // Simulated drift in HB_WEST
    ];

    const report = reconciler.reconcile("us-east-1", eastEntries, "us-west-2", westEntries);
    console.log("[*] Reconciliation report:", JSON.stringify(report, null, 2));
}
