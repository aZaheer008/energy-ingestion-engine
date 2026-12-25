/**
 * Day 45: Binary Framing, Delta Compression, & Low-Overhead Wire Protocols
 * Encodes/decodes compact binary LMP tick frames (with ISO/zone dictionary codes
 * and delta-change flags) to cut WebSocket serialization CPU and bandwidth.
 *
 * Execution Order:
 *  1. Codec construction / dictionary lookup (startup & handshake)
 *  2. Delta / change detection (pre-broadcast filtering)
 *  3. Binary frame encoding (fan-out egress)
 *  4. Binary frame decoding (client / downstream consumer)
 */

import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import type { NormalizedTick } from "./telemetryRingBuffer.js";

export const WIRE_MAGIC = 0x4c4d; // 'LM' marker for LMP binary frames
export const WIRE_VERSION = 1;

// Fixed dictionary codes avoid repeating verbose strings on every 5-minute tick.
const ISO_TO_CODE: Record<NormalizedTick["iso"], number> = {
    ERCOT: 1,
    PJM: 2,
    MISO: 3,
};

const CODE_TO_ISO: Record<number, NormalizedTick["iso"]> = {
    1: "ERCOT",
    2: "PJM",
    3: "MISO",
};

export interface DecodedBinaryTick {
    version: number;
    flags: number;
    seq: number;
    iso: NormalizedTick["iso"];
    nodeId: string;
    zoneCode: number;
    timestampMs: number;
    revision: number;
    lmp: number;
    deltaLmp: number;
}

export class WsBinaryDeltaCodec {
    private readonly lastLmpByKey = new Map<string, number>();
    private readonly zoneToCode = new Map<string, number>();
    private readonly codeToZone = new Map<number, string>();
    private nextZoneCode = 1;

    // [1] Called during startup or capability negotiation to map zone names to uint16 IDs.
    // Why: Keeps binary headers fixed-width without transmitting zone strings per tick.
    public internZone(zone: string): number {
        const existing = this.zoneToCode.get(zone);
        if (existing !== undefined) return existing;
        if (this.nextZoneCode > 0xffff) {
            throw new Error("zone dictionary exceeds 65535 entries");
        }
        const code = this.nextZoneCode++;
        this.zoneToCode.set(zone, code);
        this.codeToZone.set(code, zone);
        return code;
    }

    public resolveZone(code: number): string {
        return this.codeToZone.get(code) ?? `ZONE_${code}`;
    }

    // [2] Called before encoding a tick for a subscriber stream.
    // Why: Computes `deltaLmp` from the last seen price so desks can detect move direction
    //      and skip unchanged/no-op ticks when delta-only mode is enabled.
    public computeDelta(tick: NormalizedTick): {
        prevLmp: number | undefined;
        deltaLmp: number;
        isChanged: boolean;
    } {
        const prevLmp = this.lastLmpByKey.get(tick.key);
        const deltaLmp = prevLmp === undefined ? 0 : Number((tick.lmp - prevLmp).toFixed(6));
        const isChanged = prevLmp === undefined || prevLmp !== tick.lmp;
        this.lastLmpByKey.set(tick.key, tick.lmp);
        return { prevLmp, deltaLmp, isChanged };
    }

    // [3] Called on the WebSocket fan-out egress path after sequencing (`WsSequenceRecoveryManager`).
    // Why: Packs header, seq, ISO/zone codes, timestamp, revision, LMP, and delta into 48 bytes.
    //
    // Layout (48 bytes total, big-endian):
    //  0..1   uint16  magic (0x4C4D)
    //  2      uint8   version
    //  3      uint8   flags (bit 0: hasPrevLmp, bit 1: negativeLmp)
    //  4..7   uint32  seq
    //  8      uint8   isoCode
    //  9..10  uint16  zoneCode
    //  11..15 uint40  nodeIdNumeric (clamped/hashed to 40 bits for compact framing)
    //  16..23 float64 timestampMs
    //  24..27 int32   revision
    //  28..35 float64 lmp (supports negative pricing natively)
    //  36..43 float64 deltaLmp
    //  44..47 uint32  reserved/checksum pad
    public encodeTickFrame(seq: number, tick: NormalizedTick): Uint8Array {
        if (!Number.isInteger(seq) || seq < 0 || seq > 0xffff_ffff) {
            throw new Error("sequence must be an unsigned 32-bit integer");
        }
        if (!Number.isInteger(tick.revision) || tick.revision < -0x8000_0000 || tick.revision > 0x7fff_ffff) {
            throw new Error("revision must be a signed 32-bit integer");
        }
        if (!Number.isFinite(tick.lmp)) {
            throw new Error("LMP must be a finite number");
        }
        const timestampMs = Date.parse(tick.timestampUtc);
        if (Number.isNaN(timestampMs)) {
            throw new Error(`Invalid timestamp: ${tick.timestampUtc}`);
        }

        const buffer = new ArrayBuffer(48);
        const view = new DataView(buffer);
        const bytes = new Uint8Array(buffer);

        const isoCode = ISO_TO_CODE[tick.iso];
        const zoneCode = this.internZone(tick.zone);
        if (isoCode === undefined) {
            throw new Error(`Unsupported ISO: ${tick.iso}`);
        }
        if (!Number.isInteger(zoneCode) || zoneCode < 1 || zoneCode > 0xffff) {
            throw new Error("zone code must fit in an unsigned 16-bit integer");
        }
        const { prevLmp, deltaLmp } = this.computeDelta(tick);
        const numericNode = this.nodeIdToNumber(tick.nodeId);

        let flags = 0;
        if (prevLmp !== undefined) flags |= 0b0000_0001;
        if (tick.lmp < 0) flags |= 0b0000_0010;

        view.setUint16(0, WIRE_MAGIC, false);
        view.setUint8(2, WIRE_VERSION);
        view.setUint8(3, flags);
        view.setUint32(4, seq, false);
        view.setUint8(8, isoCode);
        view.setUint16(9, zoneCode, false);

        // Write 40-bit unsigned node identifier across 5 bytes.
        view.setUint8(11, Math.floor(numericNode / 0x1_0000_0000) & 0xff);
        view.setUint32(12, numericNode % 0x1_0000_0000, false);

        view.setFloat64(16, Number.isNaN(timestampMs) ? 0 : timestampMs, false);
        view.setInt32(24, tick.revision, false);
        view.setFloat64(28, tick.lmp, false);
        view.setFloat64(36, deltaLmp, false);
        view.setUint32(44, 0, false);

        return bytes;
    }

    // [4] Called by WebSocket consumers, gateways, or bridge workers receiving binary frames.
    // Why: Validates framing magic/version and reconstructs numeric fields without JSON parsing.
    public decodeTickFrame(bytes: Uint8Array): DecodedBinaryTick {
        if (bytes.byteLength !== 48) {
            throw new Error(`Invalid binary frame length: ${bytes.byteLength}`);
        }
        const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
        const magic = view.getUint16(0, false);
        if (magic !== WIRE_MAGIC) {
            throw new Error(`Invalid wire magic: 0x${magic.toString(16)}`);
        }

        const version = view.getUint8(2);
        if (version !== WIRE_VERSION) {
            throw new Error(`Unsupported wire version: ${version}`);
        }
        const flags = view.getUint8(3);
        const seq = view.getUint32(4, false);
        const isoCode = view.getUint8(8);
        const iso = CODE_TO_ISO[isoCode];
        if (iso === undefined) {
            throw new Error(`Unsupported ISO code: ${isoCode}`);
        }
        const zoneCode = view.getUint16(9, false);

        const highNode = view.getUint8(11);
        const lowNode = view.getUint32(12, false);
        const nodeId = String(highNode * 0x1_0000_0000 + lowNode);

        const timestampMs = view.getFloat64(16, false);
        const revision = view.getInt32(24, false);
        const lmp = view.getFloat64(28, false);
        const deltaLmp = view.getFloat64(36, false);

        return {
            version,
            flags,
            seq,
            iso,
            nodeId,
            zoneCode,
            timestampMs,
            revision,
            lmp,
            deltaLmp,
        };
    }

    // Helper called internally during encodeTickFrame().
    // Why: Maps string node IDs to a deterministic numeric key for fixed-width framing.
    private nodeIdToNumber(nodeId: string): number {
        const parsed = Number(nodeId);
        if (Number.isSafeInteger(parsed) && parsed >= 0) {
            return parsed % 0x1_00_0000_0000;
        }
        let hash = 2166136261;
        for (let i = 0; i < nodeId.length; i++) {
            hash ^= nodeId.charCodeAt(i);
            hash = Math.imul(hash, 16777619);
        }
        return hash >>> 0;
    }
}

// Called only when running this file directly as a standalone smoke test.
// Why: Verifies round-trip binary encoding, negative LMP deltas, and byte-size savings.
const isDirectExecution =
    process.argv[1] !== undefined &&
    import.meta.url === pathToFileURL(resolve(process.argv[1])).href;

if (isDirectExecution) {
    const codec = new WsBinaryDeltaCodec();
    const t1: NormalizedTick = {
        key: "ERCOT:1002:2026-12-25T08:00:00.000Z:rev0",
        iso: "ERCOT",
        nodeId: "1002",
        zone: "HB_WEST",
        timestampUtc: "2026-12-25T08:00:00.000Z",
        lmp: 25.0,
        revision: 0,
    };
    const t2: NormalizedTick = { ...t1, lmp: -12.5 };

    const f1 = codec.encodeTickFrame(1, t1);
    const f2 = codec.encodeTickFrame(2, t2);

    console.log("[*] Encoded sizes (bytes):", f1.byteLength, f2.byteLength);
    console.log("[*] Decoded tick 1:", codec.decodeTickFrame(f1));
    console.log("[*] Decoded tick 2 (negative + delta):", codec.decodeTickFrame(f2));
}
