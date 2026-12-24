/**
 * Day 42: Portfolio Project #6 – The Nodal LMP Storage Subsystem
 * Integrates Day 39 (chunked revision-safe upserts), Day 40 (bounded latest,
 * point-in-time, CAGG, and EXPLAIN reads), and Day 41 (benchmark & verified
 * chunk export) into a single storage subsystem for `IsoIngestionDaemon`.
 *
 * Execution Order:
 *  1. Subsystem construction (API/daemon startup)
 *  2. Daemon sink flush handler (every drained ring-buffer batch)
 *  3. Cockpit & settlement reads (on-demand API/risk calls)
 *  4. Plan diagnostics (staging/CI verification)
 *  5. Chunk archival & benchmark run (scheduled/ops gate)
 */

import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import type { NormalizedTick } from "./telemetryRingBuffer.js";
import {
    TimescaleLmpUpserter,
    type UpsertSummary,
} from "./timescaleLmpUpserter.js";
import {
    TimescaleLmpReader,
    type HourlyRollupRow,
    type LatestNodeLmpRow,
    type QueryableSqlExecutor,
} from "./timescaleLmpReader.js";
import {
    TimescaleStorageBenchmark,
    type BenchmarkReport,
    type ExportSink,
} from "./timescaleStorageBenchmark.js";

export interface StorageSubsystemConfig {
    upsertChunkSize: number;
    archiveBucketPrefix: string;
}

export class NodalLmpStorageSubsystem {
    private readonly upserter: TimescaleLmpUpserter;
    private readonly reader: TimescaleLmpReader;
    private readonly benchmark: TimescaleStorageBenchmark;
    private persistedTicksTotal = 0;

    // [1] Called once during service bootstrap when wiring DB pools and archive sinks.
    // Why: Centralizes write, read, and archival/benchmark collaborators behind one boundary.
    constructor(
        db: QueryableSqlExecutor,
        private readonly config: StorageSubsystemConfig = {
            upsertChunkSize: 1_000,
            archiveBucketPrefix: "s3://grid-archive/rtm_lmp",
        },
        exporter?: ExportSink
    ) {
        this.upserter = new TimescaleLmpUpserter(db, config.upsertChunkSize);
        this.reader = new TimescaleLmpReader(db);
        this.benchmark = new TimescaleStorageBenchmark(this.upserter, exporter);
    }

    // [2] Passed directly as `sinkWriter` to `IsoIngestionDaemon` on every flush.
    // Why: Persists normalized RTM ticks idempotently and tracks total committed volume.
    public async persistDaemonBatch(batch: NormalizedTick[]): Promise<UpsertSummary> {
        const summary = await this.upserter.upsertBatch(batch);
        this.persistedTicksTotal += summary.totalTicks;
        return summary;
    }

    // [3a] Called by real-time trading cockpit / risk-engine polling routes.
    // Why: Fetches the latest revision per node inside a chunk-pruned lookback window.
    public async getLatestZoneTicks(
        iso: string,
        zone: string,
        lookbackMinutes: number = 30
    ): Promise<LatestNodeLmpRow[]> {
        return this.reader.getLatestTicksByZone(iso, zone, lookbackMinutes);
    }

    // [3b] Called during settlement audits, backtests, or gate-closure replays.
    // Why: Preserves reproducible as-of LMP snapshots even after later revisions arrive.
    public async getAsOfNodeTicks(
        iso: string,
        nodeIds: string[],
        asOfUtc: string,
        lookbackMinutes: number = 60
    ): Promise<LatestNodeLmpRow[]> {
        return this.reader.getPointInTimeTicks(iso, nodeIds, asOfUtc, lookbackMinutes);
    }

    // [3c] Called by analytics/reporting APIs requesting multi-hour hub stats.
    // Why: Uses Day 38's continuous aggregate instead of scanning raw 5-minute chunks.
    public async getHourlyRollups(
        iso: string,
        zone: string,
        hoursBack: number = 24
    ): Promise<HourlyRollupRow[]> {
        return this.reader.getHourlyRollups(iso, zone, hoursBack);
    }

    // [4] Called in staging CI or after index/compression migrations.
    // Why: Verifies chunk exclusion and buffer usage on the hot latest-tick path.
    public async verifyQueryPlan(
        iso: string,
        zone: string,
        lookbackMinutes: number = 30
    ): Promise<string[]> {
        return this.reader.explainLatestTicksPlan(iso, zone, lookbackMinutes);
    }

    // [5] Called by capacity-planning runners or pre-retention archival workers.
    // Why: Benchmarks chunked writes and produces a verified export manifest before pruning.
    public async runBenchmarkAndExport(
        ticks: NormalizedTick[],
        chunkSize: number = this.config.upsertChunkSize
    ): Promise<BenchmarkReport> {
        const report = await this.benchmark.runWriteBenchmark(ticks, chunkSize);
        if (!report.exportManifest.verified) {
            throw new Error(
                `[X] Export verification failed for ${report.exportManifest.artifactPath}`
            );
        }
        return report;
    }

    // Called by /healthz, metrics scrapers, or shutdown logs.
    // Why: Exposes cumulative ticks committed through this subsystem instance.
    public getMetrics() {
        return {
            persistedTicksTotal: this.persistedTicksTotal,
            archiveBucketPrefix: this.config.archiveBucketPrefix,
        };
    }
}

// Called only when running this file directly as a standalone smoke test.
// Why: Exercises flush, read, EXPLAIN, and verified export wiring without a live DB.
const isDirectExecution =
    process.argv[1] !== undefined &&
    import.meta.url === pathToFileURL(resolve(process.argv[1])).href;

if (isDirectExecution) {
    (async () => {
        const mockDb: QueryableSqlExecutor = {
            async query<T>(sql: string, params: unknown[]) {
                if (sql.includes("EXPLAIN")) {
                    return {
                        rows: [{ "QUERY PLAN": "Custom Scan (ChunkAppend)  (chunks excluded: 6)" } as T],
                    };
                }
                void params;
                return { rows: [] as T[] };
            },
        };

        const subsystem = new NodalLmpStorageSubsystem(
            mockDb,
            { upsertChunkSize: 2, archiveBucketPrefix: "s3://grid-archive/rtm_lmp" },
            {
                async writeParquetChunk(_manifest, rows) {
                    return { writtenRows: rows.length };
                },
            }
        );

        const sample: NormalizedTick[] = [
            {
                key: "ERCOT:1001:2026-12-24T06:00:00.000Z:rev0",
                iso: "ERCOT",
                nodeId: "1001",
                zone: "HB_HOUSTON",
                timestampUtc: "2026-12-24T06:00:00.000Z",
                lmp: 52.4,
                revision: 0,
            },
            {
                key: "ERCOT:1002:2026-12-24T06:05:00.000Z:rev0",
                iso: "ERCOT",
                nodeId: "1002",
                zone: "HB_WEST",
                timestampUtc: "2026-12-24T06:05:00.000Z",
                lmp: -14.8,
                revision: 0,
            },
        ];

        const flushSummary = await subsystem.persistDaemonBatch(sample);
        const plan = await subsystem.verifyQueryPlan("ERCOT", "HB_HOUSTON", 30);
        const benchReport = await subsystem.runBenchmarkAndExport(sample, 2);

        console.log("[+] Flush summary:", flushSummary);
        console.log("[+] Plan check:", plan);
        console.log("[+] Benchmark & export:", benchReport);
        console.log("[+] Subsystem metrics:", subsystem.getMetrics());
    })();
}
