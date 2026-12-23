/**
 * Day 33: Webhooks, Streaming Parsers, & Backpressure Management
 * Processes newline-delimited (NDJSON) telemetry streams with bounded concurrency
 * and explicit pause/resume backpressure against a simulated downstream sink.
 */

import { Readable } from "node:stream";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";

export interface TelemetryTick {
    nodeId: string;
    timestamp: string;
    lmp: number;
    zone: string;
}

export interface StreamMetrics {
    parsed: number;
    written: number;
    droppedInvalid: number;
    pauseCount: number;
    // Largest number of batch records being written to the downstream sink at once.
    maxInFlight: number;
}

export class StreamingWebhookProcessor {
    // Tracks records currently inside a writeBatch call; it is decremented in finally,
    // even when the downstream write rejects or throws.
    private inFlight = 0;
    private metrics: StreamMetrics = {
        parsed: 0,
        written: 0,
        droppedInvalid: 0,
        pauseCount: 0,
        maxInFlight: 0,
    };

    constructor(
        // Pause upstream data when in-flight records reach this high-water mark.
        private readonly highWaterMark: number = 16,
        // Resume upstream data only after in-flight records fall to this level.
        private readonly lowWaterMark: number = 4,
        // Downstream writer; a slower promise or failing write creates backpressure.
        private readonly writeBatch: (batch: TelemetryTick[]) => Promise<void>,
        // Maximum number of valid records collected before a downstream write starts.
        private readonly batchSize: number = 8
    ) {}

    public async consumeNdjsonStream(stream: Readable): Promise<StreamMetrics> {
        // A chunk may end in the middle of a JSON line, so incomplete text stays buffered.
        let buffer = "";
        // Valid ticks accumulate here until the batch size is reached or the stream ends.
        let pendingBatch: TelemetryTick[] = [];
        let paused = false;

        const flushBatch = async (force = false): Promise<void> => {
            if (pendingBatch.length === 0) return;
            if (!force && pendingBatch.length < this.batchSize) return;

            // Move the batch out first so an in-progress write cannot receive new ticks.
            const batch = pendingBatch;
            pendingBatch = [];

            // Count the batch as in flight from before the write until its final outcome.
            this.inFlight += batch.length;
            if (this.inFlight > this.metrics.maxInFlight) {
                this.metrics.maxInFlight = this.inFlight;
            }

            try {
                await this.writeBatch(batch);
                this.metrics.written += batch.length;
            } finally {
                // Release the in-flight count even if writeBatch rejects.
                this.inFlight -= batch.length;
            }
        };

        for await (const chunk of stream) {
            buffer += typeof chunk === "string" ? chunk : chunk.toString("utf8");

            // Split complete newline-delimited records; keep the final partial line in buffer.
            const lines = buffer.split("\n");
            buffer = lines.pop() ?? "";

            for (const line of lines) {
                const trimmed = line.trim();
                if (!trimmed) continue;

                const tick = this.parseTick(trimmed);
                if (!tick) {
                    this.metrics.droppedInvalid++;
                    continue;
                }

                this.metrics.parsed++;
                pendingBatch.push(tick);

                if (pendingBatch.length >= this.batchSize) {
                    await flushBatch(false);
                }

                // Backpressure: pause upstream when writes reach the high-water mark.
                if (!paused && this.inFlight >= this.highWaterMark) {
                    stream.pause();
                    paused = true;
                    this.metrics.pauseCount++;

                    // Poll until the downstream in-flight count reaches the low-water mark.
                    while (this.inFlight > this.lowWaterMark) {
                        await new Promise((r) => setTimeout(r, 10));
                    }
                    stream.resume();
                    paused = false;
                }
            }
        }

        // A final NDJSON record may not end with a newline.
        const trailing = buffer.trim();
        if (trailing) {
            const tick = this.parseTick(trailing);
            if (tick) {
                this.metrics.parsed++;
                pendingBatch.push(tick);
            } else {
                this.metrics.droppedInvalid++;
            }
        }

        // Force the last partial batch into the downstream writer.
        await flushBatch(true);
        // Return a copy so outside callers cannot mutate the processor's metrics object.
        return { ...this.metrics };
    }

    private parseTick(line: string): TelemetryTick | null {
        try {
            const raw = JSON.parse(line);
            const lmp = Number(raw.lmp);
            if (!raw.nodeId || !raw.timestamp || !raw.zone || Number.isNaN(lmp)) {
                return null;
            }
            return {
                nodeId: String(raw.nodeId),
                timestamp: String(raw.timestamp),
                lmp,
                zone: String(raw.zone),
            };
        } catch {
            return null;
        }
    }
}

const isDirectExecution =
    process.argv[1] !== undefined &&
    import.meta.url === pathToFileURL(resolve(process.argv[1])).href;

if (isDirectExecution) {
    (async () => {
        const lines: string[] = [];
        for (let i = 0; i < 60; i++) {
            lines.push(
                JSON.stringify({
                    nodeId: String(1000 + (i % 10)),
                    timestamp: new Date(Date.now() + i * 1000).toISOString(),
                    lmp: i % 7 === 0 ? -14.25 : 42.5 + i,
                    zone: "HB_HOUSTON",
                })
            );
        }

        const mockStream = Readable.from(lines.map((l) => `${l}\n`));
        const processor = new StreamingWebhookProcessor(16, 4, async (batch) => {
            // Simulate slower downstream ledger/TSDB write
            await new Promise((r) => setTimeout(r, 25));
            void batch;
        });

        const metrics = await processor.consumeNdjsonStream(mockStream);
        console.log("[+] Streaming webhook completed with backpressure telemetry:", metrics);
    })();
}
