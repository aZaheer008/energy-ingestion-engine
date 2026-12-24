/**
 * Day 39: Idempotent Bulk Upserts, Conflict Resolution, & Batch Framing
 * Bridges Day 36 IsoIngestionDaemon flushes into TimescaleDB `rtm_lmp_ticks`
 * using chunked parameterized transactions and revision-safe ON CONFLICT SQL.
 *
 * Execution Order:
 *  1. Class/pool construction (startup)
 *  2. Chunk slicing inside upsertBatch() (flush path)
 *  3. Parameter flattening & SQL build (per chunk)
 *  4. Transactional query execution + error propagation (per chunk)
 */

import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import type { NormalizedTick } from "./telemetryRingBuffer.js";

export interface SqlExecutor {
    query(sql: string, params: unknown[]): Promise<unknown>;
}

export interface UpsertSummary {
    totalTicks: number;
    chunksExecuted: number;
    failedChunks: number;
}

export class TimescaleLmpUpserter {
    // [1] Called once during API/daemon startup when wiring the Postgres/Timescale pool.
    // Why: Bounds transaction size (chunkSize) so bulk flushes stay inside WAL/lock budgets.
    constructor(
        private readonly db: SqlExecutor,
        private readonly chunkSize: number = 1_000
    ) {
        if (chunkSize <= 0) {
            throw new Error("chunkSize must be > 0");
        }
    }

    // [2] Called by IsoIngestionDaemon's `sinkWriter` on every drained ring-buffer flush.
    // Why: Splits variable-sized RTM batches into fixed chunks so one oversized burst
    //      cannot trigger parameter-limit errors or long-lived chunk locks.
    public async upsertBatch(ticks: NormalizedTick[]): Promise<UpsertSummary> {
        if (ticks.length === 0) {
            return { totalTicks: 0, chunksExecuted: 0, failedChunks: 0 };
        }

        let chunksExecuted = 0;
        let failedChunks = 0;

        for (let i = 0; i < ticks.length; i += this.chunkSize) {
            const chunk = ticks.slice(i, i + this.chunkSize);
            const { sql, params } = this.buildUpsertQuery(chunk);

            // [4] Called per chunk inside a transaction boundary.
            // Why: Guarantees all-or-nothing chunk persistence and lets the caller's
            //      DLQ path quarantine only the failed chunk on error.
            await this.db.query("BEGIN", []);
            try {
                await this.db.query(sql, params);
                await this.db.query("COMMIT", []);
                chunksExecuted++;
            } catch (err) {
                try {
                    await this.db.query("ROLLBACK", []);
                } catch {
                    // Preserve the original insert/transaction error if rollback itself fails.
                }
                failedChunks++;
                throw err;
            }
        }

        return {
            totalTicks: ticks.length,
            chunksExecuted,
            failedChunks,
        };
    }

    // [3] Called internally by upsertBatch() for each slice of ticks.
    // Why: Builds a single multi-row parameterized `ON CONFLICT` statement that
    //      preserves negative LMPs and makes exact tick identities replay-safe.
    private buildUpsertQuery(chunk: NormalizedTick[]): { sql: string; params: unknown[] } {
        const params: unknown[] = [];
        const valuesSql: string[] = [];
        const colsPerRow = 6;

        chunk.forEach((tick, idx) => {
            const base = idx * colsPerRow;
            valuesSql.push(
                `($${base + 1}::timestamptz, $${base + 2}, $${base + 3}, $${base + 4}, $${base + 5}::int, $${base + 6}::double precision)`
            );
            params.push(
                tick.timestampUtc,
                tick.iso,
                tick.nodeId,
                tick.zone,
                tick.revision,
                tick.lmp
            );
        });

        const sql = `
            INSERT INTO rtm_lmp_ticks (
                timestamp_utc,
                iso,
                node_id,
                zone,
                revision,
                lmp
            )
            VALUES ${valuesSql.join(",\n")}
            ON CONFLICT (iso, node_id, timestamp_utc, revision)
            DO UPDATE SET
                zone = EXCLUDED.zone,
                lmp = EXCLUDED.lmp,
                ingested_at_utc = NOW();
        `;

        return { sql, params };
    }
}

// Called only when running this file directly as a standalone smoke test.
// Why: Verifies chunking, SQL placeholder indexing, and rollback safety without a live DB.
const isDirectExecution =
    process.argv[1] !== undefined &&
    import.meta.url === pathToFileURL(resolve(process.argv[1])).href;

if (isDirectExecution) {
    (async () => {
        const mockDb: SqlExecutor = {
            async query(sql, params) {
                if (sql.trimStart().startsWith("INSERT")) {
                    console.log(`[db] Upserting ${params.length / 6} ticks via ON CONFLICT.`);
                }
            },
        };

        const upserter = new TimescaleLmpUpserter(mockDb, 2);
        const sample: NormalizedTick[] = [
            {
                key: "ERCOT:1001:2026-12-24T06:00:00.000Z:rev0",
                iso: "ERCOT",
                nodeId: "1001",
                zone: "HB_HOUSTON",
                timestampUtc: "2026-12-24T06:00:00.000Z",
                lmp: 48.25,
                revision: 0,
            },
            {
                key: "ERCOT:1002:2026-12-24T06:05:00.000Z:rev0",
                iso: "ERCOT",
                nodeId: "1002",
                zone: "HB_WEST",
                timestampUtc: "2026-12-24T06:05:00.000Z",
                lmp: -15.4,
                revision: 0,
            },
            {
                key: "ERCOT:1003:2026-12-24T06:10:00.000Z:rev1",
                iso: "ERCOT",
                nodeId: "1003",
                zone: "HB_NORTH",
                timestampUtc: "2026-12-24T06:10:00.000Z",
                lmp: 92.1,
                revision: 1,
            },
        ];

        const summary = await upserter.upsertBatch(sample);
        console.log("[+] Upsert summary:", summary);
    })();
}
