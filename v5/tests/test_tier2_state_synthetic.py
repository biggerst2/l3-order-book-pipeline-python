"""Synthetic Tier 2 tests — book snapshot comparison gates fire correctly."""
import pytest
from unittest.mock import patch

from v5.translator.mbo_msg import MboMsg
from v5.validate.replay_harness import ReplayResult
from v5.validate.tier2_state import (
    DEPTH_TOLERANCE,
    MISMATCH_RATE_GATE,
    TOP_N,
    Tier2Report,
    _apply_dbn_event,
    _diff_minute,
    _snapshot_top_n,
    run_tier2,
)
from v5.book import L3Book


# 2026-05-14 13:35:00 UTC — within RTH
RTH_BASE_NS = 1778765700 * 1_000_000_000


def _mk_a(oid, side, price_ticks, size, ts_offset_s):
    return MboMsg(
        action="A", side=side, order_id=oid,
        price_ticks=price_ticks, size=size,
        ts_event_ns=int(RTH_BASE_NS + ts_offset_s * 1_000_000_000),
        ts_recv_ns=int(RTH_BASE_NS + ts_offset_s * 1_000_000_000),
        intra_seq=oid, flags=0,
    )


def _mk_result(msgs):
    return ReplayResult(
        mbo_msgs=msgs, feature_frames=[], telemetry=[],
        n_records_decoded=len(msgs), n_telemetry_records=0,
        final_book_snapshot=[], elapsed_seconds=0.0,
    )


def test_apply_dbn_event_round_trip():
    """L3Book primitives accept Databento-style A/C/M/R events."""
    book = L3Book()
    _apply_dbn_event(book, "A", "B", 1, 1000, 5)
    assert book.has(1) and book.get_size(1) == 5

    _apply_dbn_event(book, "M", "B", 1, 1000, 3)
    assert book.get_size(1) == 3

    _apply_dbn_event(book, "C", "B", 1, 1000, 0)
    assert not book.has(1)


def test_apply_dbn_event_clear():
    book = L3Book()
    _apply_dbn_event(book, "A", "B", 1, 1000, 5)
    _apply_dbn_event(book, "A", "A", 2, 1010, 5)
    _apply_dbn_event(book, "R", "N", 0, 0, 0)
    assert book.is_empty()


def test_snapshot_top_n_layout():
    book = L3Book()
    book.add(1, "B", 1000, 5)
    book.add(2, "B", 999, 3)
    book.add(3, "A", 1010, 4)
    snap = _snapshot_top_n(book)
    # _snapshot_top_n pads to exactly 2*TOP_N rows (bid then ask).
    assert len(snap) == 2 * TOP_N
    # Bid first (descending price)
    assert snap[0] == (1000, 5, 1)
    assert snap[1] == (999, 3, 1)
    # Bid padded slots are (0,0,0)
    assert snap[2] == (0, 0, 0)
    # Ask at TOP_N
    assert snap[TOP_N] == (1010, 4, 1)
    assert snap[TOP_N + 1] == (0, 0, 0)


def test_diff_minute_identical_no_mismatch():
    # snapshot_top_n returns variable-length lists. _diff_minute uses TOP_N
    # offset to split — so we need to pass TOP_N-padded inputs to test the
    # bid-vs-ask split logic. Use degenerate (0,0,0) padding to make the
    # boundary explicit.
    rows = [(1000, 5, 1)] + [(0, 0, 0)] * (TOP_N - 1)
    rows += [(1010, 4, 1)] + [(0, 0, 0)] * (TOP_N - 1)
    diffs = _diff_minute(0, rows, rows)
    for d in diffs:
        assert d.n_price_mismatches == 0
        assert d.n_size_mismatches == 0


def test_diff_minute_price_mismatch():
    rows_a = [(1000, 5, 1)] + [(0, 0, 0)] * (TOP_N - 1)
    rows_a += [(1010, 4, 1)] + [(0, 0, 0)] * (TOP_N - 1)
    rows_b = [(1001, 5, 1)] + [(0, 0, 0)] * (TOP_N - 1)
    rows_b += [(1010, 4, 1)] + [(0, 0, 0)] * (TOP_N - 1)
    diffs = _diff_minute(0, rows_a, rows_b)
    bid_diff = [d for d in diffs if d.side == "B"][0]
    assert bid_diff.n_price_mismatches == 1


def test_run_tier2_perfect_match_passes():
    """V5 stream and synthetic DBN snapshots are identical → gate passes."""
    msgs = [
        _mk_a(1, "B", 1000, 5, 5 * 60),
        _mk_a(2, "A", 1010, 4, 5 * 60 + 1),
    ]
    result = _mk_result(msgs)

    # Mock the DBN reconstructor to return the same minute snapshot as V5
    def _mock_dbn_snaps(*a, **k):
        from v5.validate.tier2_state import _v5_minute_snapshots
        return _v5_minute_snapshots(result)

    with patch("v5.validate.tier2_state._dbn_minute_snapshots",
               side_effect=_mock_dbn_snaps):
        report = run_tier2(result, dbn_path="dummy")

    assert report.gate_pass, f"failures: {report.failures}"
    assert report.n_minutes_compared >= 1
    assert report.mismatch_rate == 0.0


def test_run_tier2_depth_mismatch_fails():
    """V5 has size=10; DBN has size=1 → depth ratio 10 → fail."""
    msgs = [_mk_a(1, "B", 1000, 10, 5 * 60)]
    result = _mk_result(msgs)

    def _mock_dbn_snaps(*a, **k):
        # Return one snapshot at minute boundary with size=1
        book = L3Book()
        book.add(1, "B", 1000, 1)
        minute_s = (msgs[0].ts_event_ns // 60_000_000_000) * 60
        return {minute_s: _snapshot_top_n(book)}

    with patch("v5.validate.tier2_state._dbn_minute_snapshots",
               side_effect=_mock_dbn_snaps):
        report = run_tier2(result, dbn_path="dummy")

    assert not report.gate_pass
    assert report.mismatch_rate > MISMATCH_RATE_GATE
