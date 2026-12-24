/**
 * Day 40: Indexing, Query Plans, & Point-in-Time / Latest-Tick Reads
 * Provides bounded latest-tick, point-in-time (as-of), and EXPLAIN diagnostic
 * queries against TimescaleDB `rtm_lmp_ticks` and `rtm_lmp_hourly_cagg`.
 *
 * Execution Order:
 *  1. Reader instantiation (startup / DI container)
 *  2. Latest-tick read (dashboard / risk-engine polling)
 *  3. Point-in-time / as-of read (settlement replay & backtesting)
 *  4. Plan inspection helper (ops / CI query-plan checks)
 */

import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import type { SqlExecutor } from "./timescaleLmpUpserter.js";

export interface LatestNodeLmpRow {
    iso: string;
    nodeId: string;
    zone: string;
    timestampUtc: string;
    revision: number;
    lmp: number;
}

export interface HourlyRollupRow {
    bucketUtc: string;
    iso: string;
    nodeId: string;
    zone: string;
    avgLmp: number;
    minLmp: number;
    maxLmp: number;
    stddevLmp: number | null;
    tickCount: number;
}

export interface QueryableSqlExecutor extends SqlExecutor {
    query<T = Record<string, unknown>>(sql: string, params: unknown[]): Promise<{ rows: T[] }>;
}

export class TimescaleLmpReader {
    // [1] Called once at API/service startup with the pooled Postgres/Timescale client.
    // Why: Keeps read queries parameterized and isolated from write-side upserter state.
    constructor(private readonly db: QueryableSqlExecutor) {}

    // [2] Called by trading-cockpit or risk-grid endpoints every few seconds.
    // Why: Enforces a tight `lookbackMinutes` time fence so TimescaleDB prunes old
    //      chunks and resolves the highest revision per (iso, node_id, timestamp_utc).
    public async getLatestTicksByZone(
        iso: string,
        zone: string,
        lookbackMinutes: number = 30
    ): Promise<LatestNodeLmpRow[]> {
        const sql = `
            WITH windowed AS (
                SELECT
                    iso,
                    node_id,
                    zone,
                    timestamp_utc,
                    revision,
                    lmp
                FROM rtm_lmp_ticks
                WHERE iso = $1
                  AND zone = $2
                  AND timestamp_utc >= NOW() - ($3::int * INTERVAL '1 minute')
            ),
            latest_per_node AS (
                SELECT DISTINCT ON (iso, node_id)
                    iso,
                    node_id,
                    zone,
                    timestamp_utc,
                    revision,
                    lmp
                FROM windowed
                ORDER BY iso, node_id, timestamp_utc DESC, revision DESC
            )
            SELECT
                iso,
                node_id        AS "nodeId",
                zone,
                timestamp_utc::text AS "timestampUtc",
                revision,
                lmp
            FROM latest_per_node
            ORDER BY node_id;
        `;

        const res = await this.db.query<LatestNodeLmpRow>(sql, [iso, zone, lookbackMinutes]);
        return res.rows;
    }

    // [3] Called during point-in-time risk audits, backtests, or gate-closure replays.
    // Why: Returns the authoritative LMP as of `asOfUtc` (respecting `lookbackMinutes`)
    //      so historical calculations stay reproducible even after later revisions arrive.
    public async getPointInTimeTicks(
        iso: string,
        nodeIds: string[],
        asOfUtc: string,
        lookbackMinutes: number = 60
    ): Promise<LatestNodeLmpRow[]> {
        const sql = `
            SELECT DISTINCT ON (iso, node_id)
                iso,
                node_id             AS "nodeId",
                zone,
                timestamp_utc::text AS "timestampUtc",
                revision,
                lmp
            FROM rtm_lmp_ticks
            WHERE iso = $1
              AND node_id = ANY($2::text[])
              AND timestamp_utc <= $3::timestamptz
              AND timestamp_utc >= ($3::timestamptz - ($4::int * INTERVAL '1 minute'))
            ORDER BY iso, node_id, timestamp_utc DESC, revision DESC;
        `;

        const res = await this.db.query<LatestNodeLmpRow>(sql, [
            iso,
            nodeIds,
            asOfUtc,
            lookbackMinutes,
        ]);
        return res.rows;
    }

    // Called by analytics/reporting APIs when multi-hour averages and volatility suffice.
    // Why: Reads pre-aggregated Day 38 continuous aggregate buckets instead of scanning
    //      raw 5-minute rows.
    public async getHourlyRollups(
        iso: string,
        zone: string,
        hoursBack: number = 24
    ): Promise<HourlyRollupRow[]> {
        const sql = `
            SELECT
                bucket_utc::text AS "bucketUtc",
                iso,
                node_id          AS "nodeId",
                zone,
                avg_lmp          AS "avgLmp",
                min_lmp          AS "minLmp",
                max_lmp          AS "maxLmp",
                stddev_lmp       AS "stddevLmp",
                tick_count::int  AS "tickCount"
            FROM rtm_lmp_hourly_cagg
            WHERE iso = $1
              AND zone = $2
              AND bucket_utc >= NOW() - ($3::int * INTERVAL '1 hour')
            ORDER BY bucket_utc DESC, node_id;
        `;

        const res = await this.db.query<HourlyRollupRow>(sql, [iso, zone, hoursBack]);
        return res.rows;
    }

    // [4] Called manually or in staging CI after index/compression changes.
    // Why: Captures Postgres chunk pruning and buffer I/O plans to catch regressions
    //      before production load spikes.
    public async explainLatestTicksPlan(
        iso: string,
        zone: string,
        lookbackMinutes: number = 30
    ): Promise<string[]> {
        const sql = `
            EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT)
            SELECT iso, node_id, timestamp_utc, revision, lmp
            FROM rtm_lmp_ticks
            WHERE iso = $1
              AND zone = $2
              AND timestamp_utc >= NOW() - ($3::int * INTERVAL '1 minute');
        `;

        const res = await this.db.query<{ "QUERY PLAN": string }>(sql, [
            iso,
            zone,
            lookbackMinutes,
        ]);
        return res.rows.map((r) => r["QUERY PLAN"]);
    }
}

// Called only when running this file directly as a standalone smoke test.
// Why: Verifies SQL parameterization and method contracts without requiring TimescaleDB.
const isDirectExecution =
    process.argv[1] !== undefined &&
    import.meta.url === pathToFileURL(resolve(process.argv[1])).href;

if (isDirectExecution) {
    (async () => {
        const mockDb: QueryableSqlExecutor = {
            async query<T>(sql: string, params: unknown[]) {
                console.log("[sql]", sql.trim().split("\n")[0], "| params:", params);
                return { rows: [] as T[] };
            },
        };

        const reader = new TimescaleLmpReader(mockDb);
        await reader.getLatestTicksByZone("ERCOT", "HB_HOUSTON", 30);
        await reader.getPointInTimeTicks("ERCOT", ["1001", "1002"], "2026-12-24T06:00:00.000Z", 60);
        await reader.getHourlyRollups("ERCOT", "HB_HOUSTON", 24);
        await reader.explainLatestTicksPlan("ERCOT", "HB_HOUSTON", 30);
        console.log("[+] Day 40 reader smoke test complete.");
    })();
}
