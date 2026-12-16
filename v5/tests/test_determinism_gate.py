"""Determinism gate tests.

Real-data test: 9-mönster across 3 chunk alignments on a known-small
14-00 chunk file. Should PASS — chunks 1-4 are deterministic by design.
"""
import pytest
from pathlib import Path

from v5.validate import run_determinism_gate
from v5.validate.replay_harness import (
    decompress_chunk_file,
    split_blob_on_frame_boundaries,
)


CHUNK_PATH = Path(
    "live_shadow/raw/rithmic/20260514/rithmic_NQM6_14-00.pb.zst"
)


def test_split_blob_preserves_total_frames(tmp_path):
    """Splitting blob into N pieces and decoding each should yield the
    same set of (tid, payload) pairs as decoding the whole blob.
    """
    if not CHUNK_PATH.exists():
        pytest.skip("real-data chunk absent")

    blob = decompress_chunk_file(CHUNK_PATH)
    from v5.parser.envelope import iter_envelope
    all_frames = list(iter_envelope(blob))
    pieces = split_blob_on_frame_boundaries(blob, 4)
    assert len(pieces) >= 2

    piece_frames = []
    for p in pieces:
        piece_frames.extend(iter_envelope(p))
    assert len(piece_frames) == len(all_frames)
    # Spot-check first/last frame identity
    assert piece_frames[0] == all_frames[0]
    assert piece_frames[-1] == all_frames[-1]


@pytest.mark.skipif(not CHUNK_PATH.exists(), reason="real-data chunk absent")
def test_determinism_gate_passes_on_real_chunk():
    """Phase 0 deploy gate: 3 chunk-alignments yield byte-identical
    MboMsg streams.
    """
    report = run_determinism_gate(CHUNK_PATH)
    assert report.gate_pass, (
        f"determinism gate FAILED on {CHUNK_PATH.name}: "
        f"{report.failures}"
    )
    assert report.n_msgs > 0
    # All 3 comparisons should report identical streams
    for c in report.comparisons:
        assert c.identical, (
            f"{c.label_a} vs {c.label_b}: {c.first_diff_detail}"
        )


@pytest.mark.skipif(not CHUNK_PATH.exists(), reason="real-data chunk absent")
def test_determinism_gate_reproducibility_two_runs():
    """Two independent gate runs on same chunk → identical reports."""
    r1 = run_determinism_gate(CHUNK_PATH)
    r2 = run_determinism_gate(CHUNK_PATH)
    assert r1.n_msgs == r2.n_msgs
    assert r1.gate_pass == r2.gate_pass == True
