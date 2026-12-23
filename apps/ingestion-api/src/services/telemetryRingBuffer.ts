/**
 * Day 34: Normalization, Deduplication, & Memory Ring Buffering
 * Canonicalizes RTM ticks, drops exact duplicates within a bounded TTL window,
 * and stages validated ticks inside a fixed-capacity circular buffer.
 */

import { resolve } from "node:path";
import { pathToFileURL } from "node:url";

export interface RawIsoTick {
    iso: "ERCOT" | "PJM" | "MISO";
    nodeId: string | number;
    zone: string;
    timestamp: string | Date;
    lmp: number | string;
    revision?: number;
}

export interface NormalizedTick {
    key: string;
    iso: "ERCOT" | "PJM" | "MISO";
    nodeId: string;
    zone: string;
    timestampUtc: string;
    lmp: number;
    revision: number;
}

export type OverflowPolicy = "DROP_OLDEST" | "REJECT_NEWEST";

export class TelemetryRingBuffer {
    // Fixed array: memory is allocated once instead of growing with every ingested tick.
    private readonly slots: (NormalizedTick | undefined)[];
    // head points to the next slot that push() will write.
    private head = 0;
    // tail points to the next slot that drain() will read.
    private tail = 0;
    // count tracks how many valid slots currently contain ticks.
    private count = 0;

    constructor(
        private readonly capacity: number,
        private readonly overflowPolicy: OverflowPolicy = "DROP_OLDEST"
    ) {
        // A zero or negative capacity cannot represent a useful fixed-size ring.
        if (capacity <= 0) {
            throw new Error("Ring buffer capacity must be > 0");
        }
        // Allocate the complete ring once, so later pushes do not resize the array.
        this.slots = new Array(capacity);
    }

    // Called by TelemetryNormalizerPipeline.ingest() after a tick passes validation and deduplication.
    // Returns false only for REJECT_NEWEST when the ring is already full.
    public push(tick: NormalizedTick): boolean {
        if (this.count === this.capacity) {
            if (this.overflowPolicy === "REJECT_NEWEST") {
                return false;
            }
            // DROP_OLDEST: overwrite head, then move both pointers past the oldest slot.
            // tail and head both advance because one old tick is removed and one new tick is added.
            this.slots[this.head] = tick;
            this.head = (this.head + 1) % this.capacity;
            this.tail = (this.tail + 1) % this.capacity;
            return true;
        }

        // The ring is not full, so store the tick and advance the circular write pointer.
        this.slots[this.head] = tick;
        this.head = (this.head + 1) % this.capacity;
        this.count++;
        return true;
    }

    // Called by drainBuffer() (or directly by a consumer) to read and remove ticks.
    // With no maxItems argument it drains every tick currently in the ring.
    public drain(maxItems?: number): NormalizedTick[] {
        const limit = maxItems === undefined ? this.count : Math.min(maxItems, this.count);
        const out: NormalizedTick[] = [];

        for (let i = 0; i < limit; i++) {
            const item = this.slots[this.tail];
            // Clear the slot before advancing tail so a drained record cannot be read twice.
            this.slots[this.tail] = undefined;
            this.tail = (this.tail + 1) % this.capacity;
            this.count--;
            if (item) out.push(item);
        }

        return out;
    }

    // Called by callers that need to check occupancy without changing the ring.
    public size(): number {
        return this.count;
    }
}

export class TelemetryNormalizerPipeline {
    // Stores the last accepted timestamp for each normalized deduplication key.
    private readonly seen = new Map<string, number>();

    constructor(
        // Ticks with the same key are rejected if their previous accepted tick is within this window.
        private readonly dedupTtlMs: number = 60_000,
        // Defaults to a 1024-slot ring when callers do not supply their own buffer.
        private readonly ringBuffer: TelemetryRingBuffer = new TelemetryRingBuffer(1024)
    ) {}

    // Main entry point for every raw ISO tick.
    // It validates the tick, removes expired deduplication keys, checks duplicates,
    // normalizes fields, and finally attempts to place the tick into the ring.
    public ingest(raw: RawIsoTick, nowMs: number = Date.now()): {
        accepted: boolean;
        reason?: "INVALID" | "DUPLICATE" | "BUFFER_FULL";
        tick?: NormalizedTick;
    } {
        // Conversion happens before validation so the normalized pipeline never stores strings.
        const parsedTime = new Date(raw.timestamp);
        const lmp = Number(raw.lmp);
        if (
            !raw.nodeId ||
            !raw.zone ||
            Number.isNaN(parsedTime.getTime()) ||
            Number.isNaN(lmp)
        ) {
            // Return immediately; malformed ticks never reach deduplication or the ring.
            return { accepted: false, reason: "INVALID" };
        }

        // Called once per new tick before duplicate checking so old deduplication keys are cleaned.
        this.evictExpired(nowMs);

        const revision = raw.revision ?? 0;
        const timestampUtc = parsedTime.toISOString();
        // The key identifies one market revision: ISO, node, UTC timestamp, and revision number.
        const key = `${raw.iso}:${String(raw.nodeId)}:${timestampUtc}:rev${revision}`;

        const prevSeenAt = this.seen.get(key);
        if (prevSeenAt !== undefined && nowMs - prevSeenAt <= this.dedupTtlMs) {
            // Exact replay received within the TTL is discarded.
            return { accepted: false, reason: "DUPLICATE" };
        }

        // Record acceptance time before normalization and buffering; duplicate calls can now match this key.
        this.seen.set(key, nowMs);

        const tick: NormalizedTick = {
            key,
            iso: raw.iso,
            nodeId: String(raw.nodeId),
            zone: String(raw.zone),
            timestampUtc,
            lmp,
            revision,
        };

        // This is the final admission step. DROP_OLDEST accepts and overwrites; REJECT_NEWEST can reject.
        const buffered = this.ringBuffer.push(tick);
        if (!buffered) {
            return { accepted: false, reason: "BUFFER_FULL", tick };
        }

        return { accepted: true, tick };
    }

    // Convenience layer for the ring consumer. It delegates to ringBuffer.drain().
    // Call this when downstream processing is ready to receive staged normalized ticks.
    public drainBuffer(maxItems?: number): NormalizedTick[] {
        return this.ringBuffer.drain(maxItems);
    }

    // Called by ingest() before every deduplication lookup, not by a timer.
    // This lazy cleanup avoids a separate background eviction task.
    private evictExpired(nowMs: number): void {
        for (const [key, seenAt] of this.seen.entries()) {
            if (nowMs - seenAt > this.dedupTtlMs) {
                this.seen.delete(key);
            }
        }
    }
}

// ESM direct-entry check. This runs only when the compiled .js file is executed directly,
// and remains import-safe when server or test code imports the classes from this module.
const isDirectExecution =
    process.argv[1] !== undefined &&
    import.meta.url === pathToFileURL(resolve(process.argv[1])).href;

if (isDirectExecution) {
    // Demonstrate capacity 4 with DROP_OLDEST; a fifth unique record evicts the oldest record.
    const pipeline = new TelemetryNormalizerPipeline(60_000, new TelemetryRingBuffer(4, "DROP_OLDEST"));
    const base = "2026-12-23T06:00:00.000Z";

    // These two ERCOT ticks are an exact replay: only the first reaches the ring.
    const samples: RawIsoTick[] = [
        { iso: "ERCOT", nodeId: 1001, zone: "HB_HOUSTON", timestamp: base, lmp: 41.2, revision: 0 },
        { iso: "ERCOT", nodeId: 1001, zone: "HB_HOUSTON", timestamp: base, lmp: 41.2, revision: 0 }, // Replay
        { iso: "ERCOT", nodeId: 1002, zone: "HB_WEST", timestamp: base, lmp: -9.5, revision: 0 },
        { iso: "ERCOT", nodeId: 1003, zone: "HB_NORTH", timestamp: base, lmp: 55.0, revision: 0 },
        { iso: "ERCOT", nodeId: 1004, zone: "HB_SOUTH", timestamp: base, lmp: 48.1, revision: 0 },
        { iso: "ERCOT", nodeId: 1005, zone: "HB_HOUSTON", timestamp: base, lmp: 62.7, revision: 0 }, // Evicts oldest
    ];

    // ingest() is called once for each inbound tick because this is the public normalization boundary.
    const outcomes = samples.map((s) => pipeline.ingest(s, 1_700_000_000_000));
    console.log("[*] Ingestion outcomes:", outcomes.map((o) => ({ key: o.tick?.key, accepted: o.accepted, reason: o.reason })));
    // drainBuffer() is called after ingestion to remove and return the latest retained ticks.
    console.log("[*] Drained ring buffer (latest 4):", pipeline.drainBuffer());
}
