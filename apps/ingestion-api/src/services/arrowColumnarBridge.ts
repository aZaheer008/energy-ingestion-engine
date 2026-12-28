/**
 * Day 49: Apache Arrow / Columnar IPC Bridges & Zero-Copy Batch Handoffs
 * Packs normalized RTM LMP batches into a versioned columnar IPC envelope
 * (aligned Int64 timestamps, Int32 revisions, Float64 LMPs, dictionary-coded
 * ISO/zone indices, and a validity bitmask) for Polars/Rust/Python workers.
 *
 * Execution Order:
 *  1. Bridge construction / dictionary setup (startup)
 *  2. Columnar batch packing (flush / gRPC bridge egress)
 *  3. Wire serialization with header framing (transport send)
 *  4. Columnar unpacking & integrity check (worker / test consumer)
 */

import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import type { NormalizedTick } from "./telemetryRingBuffer.js";

export const IPC_MAGIC = 0x41525230; // 'ARR0'
export const IPC_VERSION = 1;

export interface ColumnarLmpBatch {
    batchId: string;
    rowCount: number;
    isoDictionary: NormalizedTick["iso"][];
    zoneDictionary: string[];
    nodeIds: string[];
    isoCodes: Uint8Array;
    zoneCodes: Uint16Array;
    revision: Int32Array;
    timestampEpochMs: Float64Array; // 64-bit IEEE timeline compatible with JS/Arrow views
    lmpUsdMwh: Float64Array;        // Signed float64 to preserve negative LMPs
    validityMask: Uint8Array;       // Bit=1 valid row, Bit=0 quarantined/null row
}

export class ArrowColumnarBridge {
    // [1] Called once when initializing the cross-runtime bridge.
    // Why: Keeps batch metadata consistent across repeated Polars/Rust IPC handoffs.
    constructor(private readonly defaultBatchPrefix = "col-batch") {}

    // [2] Called on a drained `NormalizedTick[]` batch right before sending to
    // `GridRiskBridgeService` or a shared-memory/Arrow IPC writer.
    // Why: Pivots row objects into contiguous typed columns and interns ISO/zone strings.
    public packBatch(ticks: NormalizedTick[], batchId?: string): ColumnarLmpBatch {
        const rowCount = ticks.length;
        if (rowCount > 0xffff_ffff) {
            throw new Error("batch row count exceeds uint32 IPC limits");
        }
        const isoDictionary: NormalizedTick["iso"][] = [];
        const isoIndex = new Map<NormalizedTick["iso"], number>();

        const zoneDictionary: string[] = [];
        const zoneIndex = new Map<string, number>();

        const nodeIds: string[] = new Array(rowCount);
        const isoCodes = new Uint8Array(rowCount);
        const zoneCodes = new Uint16Array(rowCount);
        const revision = new Int32Array(rowCount);
        const timestampEpochMs = new Float64Array(rowCount);
        const lmpUsdMwh = new Float64Array(rowCount);
        const validityMask = new Uint8Array(Math.ceil(rowCount / 8));

        for (let i = 0; i < rowCount; i++) {
            const t = ticks[i];

            let iCode = isoIndex.get(t.iso);
            if (iCode === undefined) {
                if (isoDictionary.length >= 256) {
                    throw new Error("ISO dictionary exceeds uint8 limits");
                }
                iCode = isoDictionary.length;
                isoDictionary.push(t.iso);
                isoIndex.set(t.iso, iCode);
            }

            let zCode = zoneIndex.get(t.zone);
            if (zCode === undefined) {
                if (zoneDictionary.length >= 65_536) {
                    throw new Error("zone dictionary exceeds uint16 limits");
                }
                zCode = zoneDictionary.length;
                zoneDictionary.push(t.zone);
                zoneIndex.set(t.zone, zCode);
            }

            const tsMs = Date.parse(t.timestampUtc);
            if (!Number.isFinite(t.lmp)) {
                throw new Error(`Invalid LMP for tick ${t.key}`);
            }
            if (!Number.isInteger(t.revision) || t.revision < -0x8000_0000 || t.revision > 0x7fff_ffff) {
                throw new Error(`Revision outside int32 range for tick ${t.key}`);
            }
            const isValid =
                Number.isFinite(t.lmp) &&
                !Number.isNaN(tsMs) &&
                t.nodeId.trim().length > 0;

            nodeIds[i] = t.nodeId;
            isoCodes[i] = iCode;
            zoneCodes[i] = zCode;
            revision[i] = t.revision;
            timestampEpochMs[i] = Number.isNaN(tsMs) ? 0 : tsMs;
            lmpUsdMwh[i] = Number.isFinite(t.lmp) ? t.lmp : 0;

            if (isValid) {
                validityMask[i >> 3] |= 1 << (i & 7);
            }
        }

        return {
            batchId: batchId ?? `${this.defaultBatchPrefix}-${Date.now()}`,
            rowCount,
            isoDictionary,
            zoneDictionary,
            nodeIds,
            isoCodes,
            zoneCodes,
            revision,
            timestampEpochMs,
            lmpUsdMwh,
            validityMask,
        };
    }

    // [3] Called on the egress boundary when shipping a columnar batch over
    // a binary transport (e.g., gRPC bytes field or IPC stream frame).
    // Why: Attaches magic/version/rowCount framing so readers can verify alignment.
    public serializeIpcFrame(batch: ColumnarLmpBatch): Uint8Array {
        if (!Number.isInteger(batch.rowCount) || batch.rowCount < 0) {
            throw new Error("Invalid IPC row count");
        }
        if (
            batch.isoCodes.byteLength !== batch.rowCount ||
            batch.zoneCodes.byteLength !== batch.rowCount * 2 ||
            batch.revision.byteLength !== batch.rowCount * 4 ||
            batch.timestampEpochMs.byteLength !== batch.rowCount * 8 ||
            batch.lmpUsdMwh.byteLength !== batch.rowCount * 8 ||
            batch.validityMask.byteLength !== Math.ceil(batch.rowCount / 8)
        ) {
            throw new Error("IPC column lengths do not match row count");
        }

        const metaJson = JSON.stringify({
            magic: IPC_MAGIC,
            version: IPC_VERSION,
            batchId: batch.batchId,
            rowCount: batch.rowCount,
            isoDictionary: batch.isoDictionary,
            zoneDictionary: batch.zoneDictionary,
            nodeIds: batch.nodeIds,
        });
        const metaBytes = new TextEncoder().encode(metaJson);

        const isoBytes = batch.isoCodes.byteLength;
        const zoneBytes = batch.zoneCodes.byteLength;
        const revBytes = batch.revision.byteLength;
        const tsBytes = batch.timestampEpochMs.byteLength;
        const lmpBytes = batch.lmpUsdMwh.byteLength;
        const maskBytes = batch.validityMask.byteLength;

        // Header: 4B magic + 4B meta length + 4B payload length
        const payloadBytes = isoBytes + zoneBytes + revBytes + tsBytes + lmpBytes + maskBytes;
        const totalSize = 12 + metaBytes.byteLength + payloadBytes;

        const out = new Uint8Array(totalSize);
        const view = new DataView(out.buffer);
        view.setUint32(0, IPC_MAGIC, false);
        view.setUint32(4, metaBytes.byteLength, false);
        view.setUint32(8, payloadBytes, false);

        let offset = 12;
        out.set(metaBytes, offset);
        offset += metaBytes.byteLength;

        out.set(batch.isoCodes, offset);
        offset += isoBytes;

        for (let i = 0; i < batch.rowCount; i++) {
            view.setUint16(offset, batch.zoneCodes[i], false);
            offset += 2;
        }

        for (let i = 0; i < batch.rowCount; i++) {
            view.setInt32(offset, batch.revision[i], false);
            offset += 4;
        }

        for (let i = 0; i < batch.rowCount; i++) {
            view.setFloat64(offset, batch.timestampEpochMs[i], false);
            offset += 8;
        }

        for (let i = 0; i < batch.rowCount; i++) {
            view.setFloat64(offset, batch.lmpUsdMwh[i], false);
            offset += 8;
        }

        out.set(batch.validityMask, offset);

        return out;
    }

    // [4] Called by a downstream consumer or round-trip verification harness.
    // Why: Reconstructs typed column views and checks magic/length invariants.
    public deserializeIpcFrame(frame: Uint8Array): ColumnarLmpBatch {
        if (frame.byteLength < 12) {
            throw new Error(`IPC frame too short: ${frame.byteLength}`);
        }
        const view = new DataView(frame.buffer, frame.byteOffset, frame.byteLength);
        const magic = view.getUint32(0, false);
        if (magic !== IPC_MAGIC) {
            throw new Error(`Invalid IPC magic: 0x${magic.toString(16)}`);
        }

        const metaLen = view.getUint32(4, false);
        const payloadLen = view.getUint32(8, false);
        if (12 + metaLen + payloadLen !== frame.byteLength) {
            throw new Error("IPC frame length does not match metadata");
        }

        const metaStart = 12;
        const metaEnd = metaStart + metaLen;
        const meta = JSON.parse(new TextDecoder().decode(frame.subarray(metaStart, metaEnd))) as {
            magic: number;
            version: number;
            batchId: string;
            rowCount: number;
            isoDictionary: NormalizedTick["iso"][];
            zoneDictionary: string[];
            nodeIds: string[];
        };

        if (meta.magic !== IPC_MAGIC) {
            throw new Error(`Invalid IPC metadata magic: 0x${meta.magic.toString(16)}`);
        }
        if (meta.version !== IPC_VERSION) {
            throw new Error(`Unsupported IPC version: ${meta.version}`);
        }
        if (!Number.isInteger(meta.rowCount) || meta.rowCount < 0) {
            throw new Error("Invalid IPC metadata row count");
        }
        if (
            !Array.isArray(meta.isoDictionary) ||
            !Array.isArray(meta.zoneDictionary) ||
            !Array.isArray(meta.nodeIds) ||
            meta.nodeIds.length !== meta.rowCount
        ) {
            throw new Error("Invalid IPC metadata arrays");
        }

        const rowCount = meta.rowCount;
        const expectedPayloadLen =
            rowCount +
            rowCount * 2 +
            rowCount * 4 +
            rowCount * 8 +
            rowCount * 8 +
            Math.ceil(rowCount / 8);
        if (payloadLen !== expectedPayloadLen) {
            throw new Error("IPC payload length does not match row count");
        }

        const maskLen = Math.ceil(rowCount / 8);
        let offset = metaEnd;

        const isoCodes = frame.slice(offset, offset + rowCount);
        offset += rowCount;

        const zoneCodes = new Uint16Array(rowCount);
        for (let i = 0; i < rowCount; i++) {
            zoneCodes[i] = view.getUint16(offset, false);
            offset += 2;
        }

        const revision = new Int32Array(rowCount);
        for (let i = 0; i < rowCount; i++) {
            revision[i] = view.getInt32(offset, false);
            offset += 4;
        }

        const timestampEpochMs = new Float64Array(rowCount);
        for (let i = 0; i < rowCount; i++) {
            timestampEpochMs[i] = view.getFloat64(offset, false);
            offset += 8;
        }

        const lmpUsdMwh = new Float64Array(rowCount);
        for (let i = 0; i < rowCount; i++) {
            lmpUsdMwh[i] = view.getFloat64(offset, false);
            offset += 8;
        }

        const validityMask = frame.slice(offset, offset + maskLen);
        for (let i = 0; i < rowCount; i++) {
            if (
                isoCodes[i] >= meta.isoDictionary.length ||
                zoneCodes[i] >= meta.zoneDictionary.length
            ) {
                throw new Error(`Invalid dictionary code in row ${i}`);
            }
            if (!Number.isFinite(lmpUsdMwh[i])) {
                throw new Error(`Invalid LMP in row ${i}`);
            }
        }

        return {
            batchId: meta.batchId,
            rowCount,
            isoDictionary: meta.isoDictionary,
            zoneDictionary: meta.zoneDictionary,
            nodeIds: meta.nodeIds,
            isoCodes,
            zoneCodes,
            revision,
            timestampEpochMs,
            lmpUsdMwh,
            validityMask,
        };
    }

    // Helper called by risk/QA consumers to check whether row `index` is valid.
    // Why: Prevents quarantined/null ticks from poisoning rolling VaR or volatility math.
    public isRowValid(batch: ColumnarLmpBatch, index: number): boolean {
        if (index < 0 || index >= batch.rowCount) return false;
        return (batch.validityMask[index >> 3] & (1 << (index & 7))) !== 0;
    }
}

// Called only when running this file directly as a standalone smoke test.
// Why: Verifies columnar packing, negative LMP preservation, and IPC round-trip.
const isDirectExecution =
    process.argv[1] !== undefined &&
    import.meta.url === pathToFileURL(resolve(process.argv[1])).href;

if (isDirectExecution) {
    const bridge = new ArrowColumnarBridge("rtm-ipc");
    const ticks: NormalizedTick[] = [
        {
            key: "ERCOT:1001:2026-12-27T06:00:00.000Z:rev0",
            iso: "ERCOT",
            nodeId: "1001",
            zone: "HB_HOUSTON",
            timestampUtc: "2026-12-27T06:00:00.000Z",
            lmp: 72.4,
            revision: 0,
        },
        {
            key: "ERCOT:1002:2026-12-27T06:05:00.000Z:rev1",
            iso: "ERCOT",
            nodeId: "1002",
            zone: "HB_WEST",
            timestampUtc: "2026-12-27T06:05:00.000Z",
            lmp: -21.8,
            revision: 1,
        },
    ];

    const packed = bridge.packBatch(ticks, "batch-day49");
    const wireBytes = bridge.serializeIpcFrame(packed);
    const decoded = bridge.deserializeIpcFrame(wireBytes);

    console.log("[*] Wire frame bytes:", wireBytes.byteLength);
    console.log("[*] Decoded LMPs:", Array.from(decoded.lmpUsdMwh));
    console.log("[*] Row validity:", [bridge.isRowValid(decoded, 0), bridge.isRowValid(decoded, 1)]);
}
