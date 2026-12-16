"""Determinism gate — Phase 0 deploy GO/NO-GO per spec v2.1 §14.

Spec §14 — Determinism requirement (verbatim):
    "Given the same .pb.zst raw frame log, V5 produces the exact same
    sequence of MboMsgs, byte-for-byte, across runs, machines, Python
    versions, and chunk-boundary alignments."

This gate enforces the chunk-boundary-alignment leg of that requirement
on a real Rithmic .pb.zst capture.

Procedure (9-mönster — 3 independent alignments):
    1. (a) Full-file single pass — read whole blob into one ReplayHarness.
    2. (b) 1-minute chunks  — split blob at frame boundaries into N pieces
           where N ≈ duration_seconds / 60, then feed all N to one harness.
    3. (c) 1-hour  chunks  — same but N ≈ duration_seconds / 3600,
           floored to >= 2.

    Compare each pair's MboMsg streams byte-identically across all 9
    fields (action, side, order_id, price_ticks, size, ts_event_ns,
    ts_recv_ns, intra_seq, flags).

    GO if all 3 streams identical; NO-GO if any field of any record
    differs.

Pure function: no I/O beyond loading the chunk file.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

from v5.translator.mbo_msg import MboMsg
from v5.validate.replay_harness import (
    ReplayHarness,
    decompress_chunk_file,
    split_blob_on_frame_boundaries,
)


@dataclass(frozen=True)
class StreamComparison:
    label_a: str
    label_b: str
    identical: bool
    n_msgs_a: int
    n_msgs_b: int
    first_diff_index: Optional[int]
    first_diff_detail: str = ""


@dataclass(frozen=True)
class DeterminismReport:
    chunk_path: str
    n_msgs: int
    n_pieces_1min: int
    n_pieces_1hour: int
    comparisons: list[StreamComparison]
    gate_pass: bool
    failures: list[str]


# ---------------------------------------------------------------------------
def _compare_mbo_streams(
    a: list[MboMsg],
    b: list[MboMsg],
    label_a: str,
    label_b: str,
) -> StreamComparison:
    """Field-by-field comparison of two MboMsg lists."""
    na = len(a)
    nb = len(b)
    if na != nb:
        return StreamComparison(
            label_a=label_a, label_b=label_b, identical=False,
            n_msgs_a=na, n_msgs_b=nb,
            first_diff_index=min(na, nb),
            first_diff_detail=f"length mismatch: {na} vs {nb}",
        )
    for i, (ma, mb) in enumerate(zip(a, b)):
        if (ma.action != mb.action or ma.side != mb.side
                or ma.order_id != mb.order_id
                or ma.price_ticks != mb.price_ticks
                or ma.size != mb.size
                or ma.ts_event_ns != mb.ts_event_ns
                or ma.ts_recv_ns != mb.ts_recv_ns
                or ma.intra_seq != mb.intra_seq
                or ma.flags != mb.flags):
            return StreamComparison(
                label_a=label_a, label_b=label_b, identical=False,
                n_msgs_a=na, n_msgs_b=nb,
                first_diff_index=i,
                first_diff_detail=f"a={ma!r} b={mb!r}",
            )
    return StreamComparison(
        label_a=label_a, label_b=label_b, identical=True,
        n_msgs_a=na, n_msgs_b=nb,
        first_diff_index=None,
    )


def _duration_seconds(blob: bytes) -> float:
    """Estimate blob duration from min/max recv_ns of the frame stream.

    Used only to pick a sane n_pieces for the 1-minute / 1-hour splits.
    """
    from v5.parser.envelope import iter_envelope
    ts_min: Optional[int] = None
    ts_max: Optional[int] = None
    for tid, payload, recv_ns in iter_envelope(blob):
        if ts_min is None or recv_ns < ts_min:
            ts_min = recv_ns
        if ts_max is None or recv_ns > ts_max:
            ts_max = recv_ns
    if ts_min is None or ts_max is None:
        return 0.0
    return (ts_max - ts_min) / 1e9


def _run_alignment(
    blob: bytes,
    n_pieces: int,
    *,
    tick_size: float = 0.25,
) -> list[MboMsg]:
    """Feed `blob` to one harness in `n_pieces` frame-aligned chunks."""
    h = ReplayHarness(tick_size=tick_size)
    pieces = split_blob_on_frame_boundaries(blob, n_pieces) if n_pieces > 1 \
        else [blob]
    for p in pieces:
        h.feed_blob(p)
    return h.finalize().mbo_msgs


def run_determinism_gate(
    chunk_path: Path,
    *,
    tick_size: float = 0.25,
) -> DeterminismReport:
    """Run the 3-alignment determinism gate on a chunk file.

    Returns DeterminismReport. gate_pass = True iff all 3 alignments
    produced byte-identical MboMsg streams.
    """
    blob = decompress_chunk_file(Path(chunk_path))

    # Determine sane piece counts
    dur = _duration_seconds(blob)
    n_1min = max(1, int(dur // 60) + 1)
    n_1hour = max(1, int(dur // 3600) + 1)

    # Always have at least 2 pieces for (b); cap (c) at >= 2 too so the
    # gate is actually doing something on small chunks.
    if n_1min < 2:
        n_1min = 2
    if n_1hour < 2:
        n_1hour = 2

    msgs_a = _run_alignment(blob, 1, tick_size=tick_size)
    msgs_b = _run_alignment(blob, n_1min, tick_size=tick_size)
    msgs_c = _run_alignment(blob, n_1hour, tick_size=tick_size)

    comparisons = [
        _compare_mbo_streams(msgs_a, msgs_b, "full", "1min"),
        _compare_mbo_streams(msgs_a, msgs_c, "full", "1hour"),
        _compare_mbo_streams(msgs_b, msgs_c, "1min", "1hour"),
    ]
    failures = [
        f"{c.label_a} vs {c.label_b}: {c.first_diff_detail}"
        for c in comparisons if not c.identical
    ]
    return DeterminismReport(
        chunk_path=str(chunk_path),
        n_msgs=len(msgs_a),
        n_pieces_1min=n_1min,
        n_pieces_1hour=n_1hour,
        comparisons=comparisons,
        gate_pass=all(c.identical for c in comparisons),
        failures=failures,
    )
