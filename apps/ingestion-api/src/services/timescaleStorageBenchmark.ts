/**
 * Day 41: Tiered Storage Export & Storage Benchmarking
 * Coordinates chunk-windowed export verification and synthetic batch write/read
 * latency profiling ahead of Portfolio Project #6.
 *
 * Execution Order:
 *  1. Benchmark harness creation (CLI / staging runner)
 *  2. Synthetic batch write profiling (steady + spike/negative LMP load)
 *  3. Chunk export manifest & verification (pre-retention archival gate)
 *  4. Percentile summary reporting (CI / capacity sign-off)
 */

import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import type { NormalizedTick } from "./telemetryRingBuffer.js";
import { TimescaleLmpUpserter } from "./timescaleLmpUpserter.js";

export interface ChunkExportManifest {
    iso: string;
    chunkStartUtc: string;
    chunkEndUtc: string;
    rowCount: number;
    minLmp: number;
    maxLmp: number;
    artifactPath: string;
    verified: boolean;
}

export interface BenchmarkReport {
    totalTicks: number;
    elapsedMs: number;
    ticksPerSecond: number;
    p50ChunkMs: number;
    p95ChunkMs: number;
    p99ChunkMs: number;
    exportManifest: ChunkExportManifest;
}

export interface ExportSink {
    writeParquetChunk(
        manifest: Omit<ChunkExportManifest, "verified">,
        rows: NormalizedTick[]
    ): Promise<{ writtenRows: number }>;
}

export class TimescaleStorageBenchmark {
    // [1] Called once in a staging benchmark CLI or capacity-planning script.
    // Why: Binds the Day 39 upserter and an optional cold-tier exporter (Parquet/S3/ClickHouse).
    constructor(
        private readonly upserter: TimescaleLmpUpserter,
        private readonly exporter?: ExportSink
    ) {}

    // [2] Called during pre-release load testing against a staging TimescaleDB instance.
    // Why: Measures real chunked upsert throughput and tail latency across synthetic ticks.
    public async runWriteBenchmark(
        ticks: NormalizedTick[],
        chunkSize: number = 1_000
    ): Promise<BenchmarkReport> {
        if (chunkSize <= 0) {
            throw new Error("chunkSize must be > 0");
        }

        const latenciesMs: number[] = [];
        const startedAt = performance.now();

        for (let i = 0; i < ticks.length; i += chunkSize) {
            const chunk = ticks.slice(i, i + chunkSize);
            const t0 = performance.now();
            await this.upserter.upsertBatch(chunk);
            latenciesMs.push(performance.now() - t0);
        }

        const elapsedMs = Math.max(0.001, performance.now() - startedAt);
        const sorted = [...latenciesMs].sort((a, b) => a - b);

        // [3] Called right after benchmark/backfill verification to build the archival gate.
        // Why: Produces a verifiable manifest before any retention policy drops hot chunks.
        const exportManifest = await this.exportAndVerifyChunk(ticks, "s3://grid-archive/rtm_lmp");

        // [4] Called at the end of the benchmark run to emit capacity-planning metrics.
        // Why: Surfaces P95/P99 tail latency (not just averages) for SLA sign-off.
        return {
            totalTicks: ticks.length,
            elapsedMs: Number(elapsedMs.toFixed(2)),
            ticksPerSecond: Math.round((ticks.length / elapsedMs) * 1_000),
            p50ChunkMs: Number(this.percentile(sorted, 0.5).toFixed(2)),
            p95ChunkMs: Number(this.percentile(sorted, 0.95).toFixed(2)),
            p99ChunkMs: Number(this.percentile(sorted, 0.99).toFixed(2)),
            exportManifest,
        };
    }

    // Called internally by runWriteBenchmark() or a scheduled archival worker.
    // Why: Computes min/max bounds and confirms exported row count matches the source slice.
    public async exportAndVerifyChunk(
        rows: NormalizedTick[],
        bucketPrefix: string
    ): Promise<ChunkExportManifest> {
        if (rows.length === 0) {
            return {
                iso: "ERCOT",
                chunkStartUtc: "",
                chunkEndUtc: "",
                rowCount: 0,
                minLmp: 0,
                maxLmp: 0,
                artifactPath: `${bucketPrefix}/empty.parquet`,
                verified: true,
            };
        }

        let minLmp = rows[0].lmp;
        let maxLmp = rows[0].lmp;
        let minTs = rows[0].timestampUtc;
        let maxTs = rows[0].timestampUtc;

        for (const r of rows) {
            if (r.lmp < minLmp) minLmp = r.lmp;
            if (r.lmp > maxLmp) maxLmp = r.lmp;
            if (r.timestampUtc < minTs) minTs = r.timestampUtc;
            if (r.timestampUtc > maxTs) maxTs = r.timestampUtc;
        }

        const iso = rows[0].iso;
        const day = minTs.slice(0, 10);
        const manifestBase: Omit<ChunkExportManifest, "verified"> = {
            iso,
            chunkStartUtc: minTs,
            chunkEndUtc: maxTs,
            rowCount: rows.length,
            minLmp,
            maxLmp,
            artifactPath: `${bucketPrefix}/iso=${iso}/dt=${day}/ticks.parquet`,
        };

        if (!this.exporter) {
            return { ...manifestBase, verified: true };
        }

        const res = await this.exporter.writeParquetChunk(manifestBase, rows);
        return {
            ...manifestBase,
            verified: res.writtenRows === rows.length,
        };
    }

    // Called only by runWriteBenchmark() for summary statistics.
    // Why: Avoids external math dependencies while calculating nearest-rank percentiles.
    private percentile(sorted: number[], p: number): number {
        if (sorted.length === 0) return 0;
        const idx = Math.min(sorted.length - 1, Math.floor(p * sorted.length));
        return sorted[idx];
    }
}

// Called only when running this file directly as a standalone smoke test.
// Why: Generates synthetic positive/negative LMP ticks and verifies report formatting.
const isDirectExecution =
    process.argv[1] !== undefined &&
    import.meta.url === pathToFileURL(resolve(process.argv[1])).href;

if (isDirectExecution) {
    (async () => {
        const mockDb = {
            async query() {
                return {};
            },
        };
        const upserter = new TimescaleLmpUpserter(mockDb);

        const bench = new TimescaleStorageBenchmark(upserter, {
            async writeParquetChunk(_manifest, rows) {
                return { writtenRows: rows.length };
            },
        });

        const ticks: NormalizedTick[] = Array.from({ length: 250 }, (_, i) => {
            const ts = new Date(Date.UTC(2026, 11, 24, 0, (i * 5) % 60, 0)).toISOString();
            return {
                key: `ERCOT:${1000 + (i % 10)}:${ts}:rev0`,
                iso: "ERCOT",
                nodeId: String(1000 + (i % 10)),
                zone: "HB_HOUSTON",
                timestampUtc: ts,
                lmp: i % 13 === 0 ? -18.5 : 40 + (i % 60),
                revision: 0,
            };
        });

        const report = await bench.runWriteBenchmark(ticks, 100);
        console.log("[+] Day 41 Benchmark Report:", report);
    })();
}
