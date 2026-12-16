"""BboRing — append/lookup/window-eviction/determinism."""
import pytest
from v5.book import BboRing, BboSnapshot


MS = 1_000_000  # 1 ms in ns


def test_bbo_ring_basic_insert_and_lookup():
    r = BboRing(window_ms=50)
    r.update(1000 * MS, bid_ticks=21000, ask_ticks=21005, bid_size=10, ask_size=12)
    snap = r.lookup(1000 * MS)
    assert snap is not None
    assert snap.bid_ticks == 21000
    assert snap.ask_ticks == 21005
    assert snap.bid_size == 10
    assert snap.ask_size == 12
    assert snap.ts_event_ns == 1000 * MS


def test_bbo_ring_lookup_returns_most_recent_le_query():
    r = BboRing(window_ms=50)
    r.update(1000 * MS, 100, 105, 1, 1)
    r.update(1005 * MS, 101, 106, 2, 2)
    r.update(1010 * MS, 102, 107, 3, 3)
    snap = r.lookup(1007 * MS)
    assert snap is not None
    assert snap.ts_event_ns == 1005 * MS
    assert snap.bid_ticks == 101


def test_bbo_ring_lookup_before_first_returns_none():
    r = BboRing(window_ms=50)
    r.update(1000 * MS, 100, 105, 1, 1)
    assert r.lookup(500 * MS) is None


def test_bbo_ring_lookup_empty_returns_none():
    r = BboRing(window_ms=50)
    assert r.lookup(1000 * MS) is None


def test_bbo_ring_window_eviction():
    r = BboRing(window_ms=50)
    r.update(1000 * MS, 100, 105, 1, 1)
    r.update(1010 * MS, 101, 106, 1, 1)
    # After this update, "now" = 1060ms; cutoff = 1010ms; first should be evicted
    r.update(1060 * MS, 102, 107, 1, 1)
    assert len(r) == 2   # 1010ms + 1060ms remain
    # The 1000ms snapshot is gone — lookup at 1005ms returns None
    assert r.lookup(1005 * MS) is None


def test_bbo_ring_lookup_outside_window_returns_none():
    """Even if snapshot is still in buffer, it's stale if older than window."""
    r = BboRing(window_ms=50)
    r.update(1000 * MS, 100, 105, 1, 1)
    # Query 1060ms later: snapshot is older than 50 ms window → None
    assert r.lookup(1060 * MS) is None


def test_bbo_ring_lookup_at_exact_window_boundary_inclusive():
    """A snapshot ts_event_ns = query - window_ns is still in window
    (cutoff is `< cutoff`, not `<=`)."""
    r = BboRing(window_ms=50)
    r.update(1000 * MS, 100, 105, 1, 1)
    # cutoff = 1050 - 50 = 1000; snap ts = 1000; 1000 < 1000 false → kept
    snap = r.lookup(1050 * MS)
    assert snap is not None
    assert snap.ts_event_ns == 1000 * MS


def test_bbo_ring_invalid_window_raises():
    with pytest.raises(ValueError):
        BboRing(window_ms=0)
    with pytest.raises(ValueError):
        BboRing(window_ms=-5)


def test_bbo_ring_determinism_same_sequence_same_lookups():
    seq = [
        (1000 * MS, 100, 105, 1, 1),
        (1003 * MS, 101, 106, 2, 2),
        (1009 * MS, 102, 107, 3, 3),
        (1020 * MS, 103, 108, 4, 4),
    ]
    r1 = BboRing(window_ms=50)
    r2 = BboRing(window_ms=50)
    for args in seq:
        r1.update(*args)
        r2.update(*args)
    for q in [999 * MS, 1004 * MS, 1009 * MS, 1015 * MS, 1025 * MS]:
        assert r1.lookup(q) == r2.lookup(q), f"divergence at q={q}"


def test_bbo_snapshot_mid_ticks_property():
    s = BboSnapshot(bid_ticks=100, ask_ticks=104, bid_size=1, ask_size=1, ts_event_ns=0)
    assert s.mid_ticks == 102.0


def test_bbo_snapshot_mid_ticks_returns_none_when_missing_side():
    s = BboSnapshot(bid_ticks=None, ask_ticks=104, bid_size=0, ask_size=1, ts_event_ns=0)
    assert s.mid_ticks is None
    s = BboSnapshot(bid_ticks=100, ask_ticks=None, bid_size=1, ask_size=0, ts_event_ns=0)
    assert s.mid_ticks is None


def test_bbo_ring_clear():
    r = BboRing(window_ms=50)
    r.update(1000 * MS, 100, 105, 1, 1)
    assert len(r) == 1
    r.clear()
    assert len(r) == 0
    assert r.lookup(1000 * MS) is None


def test_bbo_ring_handles_none_sides():
    """One-sided book is valid input."""
    r = BboRing(window_ms=50)
    r.update(1000 * MS, bid_ticks=None, ask_ticks=21005, bid_size=0, ask_size=5)
    snap = r.lookup(1000 * MS)
    assert snap is not None
    assert snap.bid_ticks is None
    assert snap.mid_ticks is None
