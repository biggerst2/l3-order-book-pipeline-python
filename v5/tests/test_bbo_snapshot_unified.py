"""Verify the single canonical BboSnapshot type is used everywhere
(chunk 6a tech-debt fix)."""
from __future__ import annotations

from v5.book.bbo_ring import BboSnapshot as BookBboSnapshot
from v5.translator.rithmic_to_dbn import BboSnapshot as TranslatorBboSnapshot


def test_bbo_snapshot_is_single_class():
    # Identity: re-exported, not redefined.
    assert TranslatorBboSnapshot is BookBboSnapshot


def test_bbo_snapshot_has_ts_event_ns_field():
    """Field unified on the chunk-3 name `ts_event_ns`; legacy `ts_ns` gone."""
    snap = BookBboSnapshot(
        bid_ticks=100, ask_ticks=101, bid_size=5, ask_size=7, ts_event_ns=1_000,
    )
    assert snap.ts_event_ns == 1_000
    assert not hasattr(snap, "ts_ns")


def test_bbo_ring_returns_unified_type():
    from v5.book.bbo_ring import BboRing
    r = BboRing(window_ms=50)
    r.update(ts_event_ns=1_000_000_000, bid_ticks=100, ask_ticks=101,
             bid_size=5, ask_size=7)
    snap = r.lookup(1_000_000_000)
    assert snap is not None
    assert isinstance(snap, TranslatorBboSnapshot)


def test_replay_harness_wires_bbo_ring_directly_no_adapter():
    """The chunk-5 _BboRingAdapter is gone; harness wires BboRing direct."""
    from v5.validate import replay_harness
    assert not hasattr(replay_harness, "_BboRingAdapter")
