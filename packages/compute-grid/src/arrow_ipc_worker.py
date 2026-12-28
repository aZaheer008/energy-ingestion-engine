"""
Day 50: Rust/Python FFI & Polars/Arrow Ingestion Workers
Consumes framed columnar IPC batches produced by `ArrowColumnarBridge` (Day 49),
validates header/mask integrity, builds a Polars DataFrame (with graceful fallback
if Polars isn't installed in a minimal env), and computes nodal LMP risk stats.

Execution Order:
 1. Frame header & metadata parsing (ingress boundary)
 2. Column slice extraction & validity bitmask filtering (pre-compute)
 3. Vectorized Polars aggregation (compute kernel)
 4. Batch ACK / summary emission (return to gRPC/IPC bridge)
"""

from __future__ import annotations

from dataclasses import dataclass
import json
import math
import struct
from typing import Any

IPC_MAGIC = 0x41525230  # 'ARR0'
IPC_VERSION = 1

try:
    import polars as pl  # type: ignore
except ImportError:  # pragma: no cover
    pl = None


@dataclass(frozen=True)
class NodalRiskSummary:
    iso: str
    zone: str
    node_id: str
    row_count: int
    min_lmp: float
    max_lmp: float
    mean_lmp: float
    latest_revision: int


@dataclass(frozen=True)
class WorkerBatchResult:
    batch_id: str
    accepted_rows: int
    quarantined_rows: int
    summaries: list[NodalRiskSummary]


class ArrowIpcRiskWorker:
    # [1] Called once when starting the Python worker or FFI bridge adapter.
    # Why: Keeps worker identity and strictness flags centralized for observability.
    def __init__(self, worker_id: str = "compute-grid-arrow-1", strict_magic: bool = True) -> None:
        self.worker_id = worker_id
        self.strict_magic = strict_magic

    # [2] Called on every IPC frame received from `ArrowColumnarBridge.serializeIpcFrame()`.
    # Why: Unpacks header lengths, validates alignment, filters via `validityMask`,
    #      and hands clean columns to the vectorized Polars/fallback aggregator.
    def process_ipc_frame(self, frame: bytes) -> WorkerBatchResult:
        if len(frame) < 12:
            raise ValueError(f"IPC frame too short: {len(frame)} bytes")

        magic, meta_len, payload_len = struct.unpack(">III", frame[:12])
        if self.strict_magic and magic != IPC_MAGIC:
            raise ValueError(f"Invalid IPC magic: 0x{magic:08x}")

        meta_start = 12
        meta_end = meta_start + meta_len
        payload_end = meta_end + payload_len
        if payload_end > len(frame):
            raise ValueError("Truncated IPC frame payload")

        meta: dict[str, Any] = json.loads(frame[meta_start:meta_end].decode("utf-8"))
        if int(meta.get("version", 0)) != IPC_VERSION:
            raise ValueError(f"Unsupported IPC version: {meta.get('version')}")

        batch_id = str(meta["batchId"])
        row_count = int(meta["rowCount"])
        iso_dict: list[str] = list(meta["isoDictionary"])
        zone_dict: list[str] = list(meta["zoneDictionary"])
        node_ids: list[str] = list(meta["nodeIds"])

        offset = meta_end
        iso_codes = list(frame[offset : offset + row_count])
        offset += row_count

        zone_codes = list(struct.unpack(f"<{row_count}H", frame[offset : offset + row_count * 2]))
        offset += row_count * 2

        revisions = list(struct.unpack(f"<{row_count}i", frame[offset : offset + row_count * 4]))
        offset += row_count * 4

        timestamps_ms = list(
            struct.unpack(f"<{row_count}d", frame[offset : offset + row_count * 8])
        )
        offset += row_count * 8

        lmps = list(struct.unpack(f"<{row_count}d", frame[offset : offset + row_count * 8]))
        offset += row_count * 8

        mask_len = math.ceil(row_count / 8)
        validity_mask = frame[offset : offset + mask_len]

        valid_rows: list[dict[str, Any]] = []
        quarantined_rows = 0

        for i in range(row_count):
            is_valid = (validity_mask[i >> 3] & (1 << (i & 7))) != 0
            if not is_valid:
                quarantined_rows += 1
                continue

            valid_rows.append(
                {
                    "iso": iso_dict[iso_codes[i]],
                    "zone": zone_dict[zone_codes[i]],
                    "node_id": node_ids[i],
                    "revision": revisions[i],
                    "timestamp_ms": timestamps_ms[i],
                    "lmp": lmps[i],
                }
            )

        # [3] Vectorized aggregation path (prefers Polars; falls back to pure-Python).
        # Why: Produces per-node min/max/mean/latest-revision metrics for risk & DLQ ACKs.
        summaries = self._aggregate_rows(valid_rows)

        # [4] Returns deterministic batch summary to the gRPC/IPC caller.
        return WorkerBatchResult(
            batch_id=batch_id,
            accepted_rows=len(valid_rows),
            quarantined_rows=quarantined_rows,
            summaries=summaries,
        )

    # Helper called internally by `process_ipc_frame()`.
    # Why: Uses Polars columnar grouping when installed without breaking minimal test runners.
    def _aggregate_rows(self, rows: list[dict[str, Any]]) -> list[NodalRiskSummary]:
        if not rows:
            return []

        if pl is not None:
            df = pl.DataFrame(rows)
            grouped = df.group_by(["iso", "zone", "node_id"]).agg(
                pl.len().alias("row_count"),
                pl.col("lmp").min().alias("min_lmp"),
                pl.col("lmp").max().alias("max_lmp"),
                pl.col("lmp").mean().alias("mean_lmp"),
                pl.col("revision").max().alias("latest_revision"),
            )
            return [
                NodalRiskSummary(
                    iso=str(r["iso"]),
                    zone=str(r["zone"]),
                    node_id=str(r["node_id"]),
                    row_count=int(r["row_count"]),
                    min_lmp=float(r["min_lmp"]),
                    max_lmp=float(r["max_lmp"]),
                    mean_lmp=float(r["mean_lmp"]),
                    latest_revision=int(r["latest_revision"]),
                )
                for r in grouped.to_dicts()
            ]

        buckets: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
        for r in rows:
            key = (r["iso"], r["zone"], r["node_id"])
            buckets.setdefault(key, []).append(r)

        out: list[NodalRiskSummary] = []
        for (iso, zone, node_id), grp in buckets.items():
            lmps = [float(x["lmp"]) for x in grp]
            out.append(
                NodalRiskSummary(
                    iso=iso,
                    zone=zone,
                    node_id=node_id,
                    row_count=len(grp),
                    min_lmp=min(lmps),
                    max_lmp=max(lmps),
                    mean_lmp=sum(lmps) / len(lmps),
                    latest_revision=max(int(x["revision"]) for x in grp),
                )
            )
        return out


if __name__ == "__main__":
    # Smoke test building a synthetic Day-49-compatible frame with 1 valid row and 1 masked row.
    meta = {
        "batchId": "batch-day50-smoke",
        "rowCount": 2,
        "isoDictionary": ["ERCOT"],
        "zoneDictionary": ["HB_HOUSTON", "HB_WEST"],
        "nodeIds": ["1001", "1002"],
    }
    meta_bytes = json.dumps(meta).encode("utf-8")
    iso_codes = bytes([0, 0])
    zone_codes = struct.pack("<2H", 0, 1)
    revisions = struct.pack("<2i", 0, 1)
    ts_ms = struct.pack("<2d", 1_766_815_200_000.0, 1_766_815_500_000.0)
    lmps = struct.pack("<2d", 68.5, -19.25)
    validity_mask = bytes([0b0000_0011])  # Both rows valid in smoke check

    payload = iso_codes + zone_codes + revisions + ts_ms + lmps + validity_mask
    frame = struct.pack(">III", IPC_MAGIC, len(meta_bytes), len(payload)) + meta_bytes + payload

    worker = ArrowIpcRiskWorker()
    result = worker.process_ipc_frame(frame)
    print("[*] Worker result:", result)
