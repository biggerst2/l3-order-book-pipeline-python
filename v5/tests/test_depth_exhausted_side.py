"""Path A unit tests for `depth_exhausted_side` and
`depth_exhausted_side_stale` features (added 2026-05-19).

See docstring on `FeatureFrame.depth_exhausted_side` in
`v5/features/frame.py` for the mechanism background.

Two features under test:
  - depth_exhausted_side: parallel raw L3 read at current best.
    Mathematically always 0 in V5 because L3Book maintains BBO
    consistency. Tests confirm the always-0 invariant on healthy
    book states.
  - depth_exhausted_side_stale: previous BboRing snapshot price vs
    current L3Book depth. Goes to +/-1 when the prior best-price
    level has been fully drained between snapshots.

Both:
  +1 → ask side exhausted (no sellers at reported price)
  -1 → bid side exhausted (no buyers at reported price)
   0 → both sides have depth (or both empty → ambiguous, falls to 0)
"""
from __future__ import annotations

from v5.book.bbo_ring import BboRing
from v5.book.l3_book import L3Book
from v5.features.pipeline import FeaturePipeline
from v5.tests._feature_helpers import mk_msg


# ----------------------------------------------------------------------
# L3Book.level_size — helper for stale-price queries
# ----------------------------------------------------------------------
def test_l3_level_size_returns_total_at_price() -> None:
    book = L3Book()
    book.add(1, "B", 100, 5)
    book.add(2, "B", 100, 3)
    book.add(3, "B", 99, 7)
    book.add(4, "A", 102, 4)

    assert book.level_size("B", 100) == 8
    assert book.level_size("B", 99) == 7
    assert book.level_size("B", 98) == 0       # empty level
    assert book.level_size("A", 102) == 4
    assert book.level_size("A", 103) == 0
    assert book.level_size("X", 100) == 0      # invalid side


def test_l3_level_size_after_delete() -> None:
    book = L3Book()
    book.add(1, "B", 100, 5)
    book.add(2, "B", 100, 3)
    assert book.level_size("B", 100) == 8
    book.delete(1)
    assert book.level_size("B", 100) == 3
    book.delete(2)
    assert book.level_size("B", 100) == 0


# ----------------------------------------------------------------------
# BboRing.lookup_prev — second-most-recent snapshot
# ----------------------------------------------------------------------
def test_bbo_ring_lookup_prev_none_when_one_or_zero_snaps() -> None:
    ring = BboRing(window_ms=50)
    assert ring.lookup_prev(1_000_000_000) is None
    ring.update(1_000_000_000, 100, 102, 5, 4)
    # Only one snapshot — no prev
    assert ring.lookup_prev(1_000_000_000) is None


def test_bbo_ring_lookup_prev_returns_second_most_recent() -> None:
    ring = BboRing(window_ms=50)
    ring.update(1_000_000_000, 100, 102, 5, 4)
    ring.update(1_000_010_000, 100, 102, 6, 4)
    ring.update(1_000_020_000, 101, 102, 2, 4)

    # Query at ts = 1_000_025_000:
    #   - lookup()      → snap at 1_000_020_000 (best=101)
    #   - lookup_prev() → snap at 1_000_010_000 (best=100, sz=6)
    cur = ring.lookup(1_000_025_000)
    prev = ring.lookup_prev(1_000_025_000)
    assert cur is not None
    assert cur.bid_ticks == 101
    assert prev is not None
    assert prev.bid_ticks == 100
    assert prev.bid_size == 6
    assert prev.ts_event_ns == 1_000_010_000


def test_bbo_ring_lookup_prev_respects_window() -> None:
    """If the prior snapshot is outside the 50ms window from the query,
    return None. (Eviction may have removed it; even if not, semantic stale.)
    """
    ring = BboRing(window_ms=50)
    ring.update(1_000_000_000, 100, 102, 5, 4)     # t=1.000s
    ring.update(1_080_000_000, 100, 102, 6, 4)     # t=1.080s

    # Query at t=1.080s: latest is the second snap, prev (t=1.000s) is
    # 80ms back — outside the 50ms window. lookup_prev should return None.
    prev = ring.lookup_prev(1_080_000_000)
    assert prev is None


# ----------------------------------------------------------------------
# depth_exhausted_side (literal interpretation) — invariant: always 0
# ----------------------------------------------------------------------
def test_depth_exhausted_side_always_zero_under_healthy_book() -> None:
    """Under any sequence of A/C/M events that keep the book non-empty
    on both sides, V5's L3Book always reports a best price at a
    non-empty level. depth_exhausted_side stays 0.
    """
    pipe = FeaturePipeline(symbol="NQM6")
    pipe.on_event(mk_msg(action="A", side="B", size=10, ts=100_000_000,
                         order_id=1, price_ticks=100))
    pipe.on_event(mk_msg(action="A", side="A", size=5, ts=200_000_000,
                         order_id=2, price_ticks=103))
    # Cancel some of the bid (still depth left)
    pipe.on_event(mk_msg(action="A", side="B", size=2, ts=300_000_000,
                         order_id=3, price_ticks=100))
    pipe.on_event(mk_msg(action="C", side="B", size=0, ts=400_000_000,
                         order_id=1))
    frame = pipe.flush()
    assert frame is not None
    # Best bid 100 (size 2 from oid 3); best ask 103 (size 5)
    assert frame.bid_ticks == 100
    assert frame.bid_size == 2
    assert frame.ask_ticks == 103
    assert frame.ask_size == 5
    # Both sides have depth → 0
    assert frame.depth_exhausted_side == 0


def test_depth_exhausted_side_one_side_only() -> None:
    """If one side is entirely empty at bar-end, the feature picks that
    side. Bid-only book: best ask is None → cur_ba_sz = 0,
    cur_bb_sz > 0 → +1 (ask exhausted, bullish indicator).
    """
    pipe = FeaturePipeline(symbol="NQM6")
    pipe.on_event(mk_msg(action="A", side="B", size=10, ts=100_000_000,
                         order_id=1, price_ticks=100))
    frame = pipe.flush()
    assert frame is not None
    assert frame.bid_ticks == 100
    assert frame.ask_ticks is None
    assert frame.depth_exhausted_side == +1


def test_depth_exhausted_side_bid_only_empty() -> None:
    """Ask-only book: best bid is None → cur_bb_sz = 0,
    cur_ba_sz > 0 → -1 (bid exhausted, bearish indicator).
    """
    pipe = FeaturePipeline(symbol="NQM6")
    pipe.on_event(mk_msg(action="A", side="A", size=5, ts=100_000_000,
                         order_id=1, price_ticks=103))
    frame = pipe.flush()
    assert frame is not None
    assert frame.bid_ticks is None
    assert frame.ask_ticks == 103
    assert frame.depth_exhausted_side == -1


def test_depth_exhausted_side_empty_book() -> None:
    """Empty book: both sides empty → both sz=0 → falls to 0 (ambiguous)."""
    pipe = FeaturePipeline(symbol="NQM6")
    # Need at least one event for a bar to be sealed
    pipe.on_event(mk_msg(action="N", side="N", size=0, ts=100_000_000))
    frame = pipe.flush()
    assert frame is not None
    assert frame.depth_exhausted_side == 0


# ----------------------------------------------------------------------
# depth_exhausted_side_stale (diagnostic stretch) — driven via BboRing
# ----------------------------------------------------------------------
def test_depth_exhausted_side_stale_zero_without_bbo_ring() -> None:
    """No bbo_ring wired → feature stays 0."""
    pipe = FeaturePipeline(symbol="NQM6")  # no bbo_ring
    pipe.on_event(mk_msg(action="A", side="B", size=10, ts=100_000_000,
                         order_id=1, price_ticks=100))
    pipe.on_event(mk_msg(action="A", side="A", size=5, ts=200_000_000,
                         order_id=2, price_ticks=103))
    frame = pipe.flush()
    assert frame is not None
    assert frame.depth_exhausted_side_stale == 0


def test_depth_exhausted_side_stale_zero_when_levels_persist() -> None:
    """If the prior bbo_ring snapshot's prices STILL have depth in the
    L3Book at bar-end, stale-feature is 0.
    """
    ring = BboRing(window_ms=50)
    book = L3Book()
    pipe = FeaturePipeline(symbol="NQM6", book=book, bbo_ring=ring)

    # First event: add bid + ask, snapshot ring before event
    book.add(1, "B", 100, 10)
    book.add(2, "A", 103, 5)
    ring.update(960_000_000, 100, 103, 10, 5)
    ring.update(980_000_000, 100, 103, 10, 5)
    pipe.on_event(mk_msg(action="N", side="N", size=0, ts=980_000_000))

    frame = pipe.flush()
    assert frame is not None
    # bb=100 sz=10, ba=103 sz=5 still — no exhaustion
    assert frame.depth_exhausted_side_stale == 0


def test_depth_exhausted_side_stale_plus_one_when_ask_level_drained() -> None:
    """Scenario: prior bbo_ring snapshot reported ask=103. By bar-end the
    103 level was fully consumed and best ask moved to 104. The L3Book
    now reports best=104 (non-zero depth), but querying the STALE ask
    price 103 finds 0 depth → +1 (ask exhausted at stale price).
    """
    ring = BboRing(window_ms=50)
    book = L3Book()
    pipe = FeaturePipeline(symbol="NQM6", book=book, bbo_ring=ring)

    # Build initial book: bid 100/10, ask 103/5, ask 104/7
    book.add(1, "B", 100, 10)
    book.add(2, "A", 103, 5)
    book.add(3, "A", 104, 7)

    # Bar-end will be 999_999_999 ns (bar_start_ns=0). Place snapshots
    # within the 50ms BboRing window of bar-end (i.e. >= 950_000_000 ns).
    ring.update(960_000_000, 100, 103, 10, 5)

    # Drain the 103 level
    book.delete(2)

    # Latest ring snapshot at ts=980ms: best ask is now 104
    ring.update(980_000_000, 100, 104, 10, 7)

    # Drive a pipeline event so a bar gets sealed at flush()
    pipe.on_event(mk_msg(action="N", side="N", size=0, ts=980_000_000))
    frame = pipe.flush()
    assert frame is not None

    # Current best ask is 104, depth_exhausted_side reads current best
    # which has depth → 0
    assert frame.depth_exhausted_side == 0

    # Stale ask price was 103, but level 103 was drained → stale ask
    # depth = 0, stale bid depth = 10 → +1 (ask exhausted at stale)
    assert frame.depth_exhausted_side_stale == +1


def test_depth_exhausted_side_stale_minus_one_when_bid_level_drained() -> None:
    """Symmetric case: prior snapshot reported bid=100. Bid level drained
    between snapshots → stale bid depth = 0 → -1.
    """
    ring = BboRing(window_ms=50)
    book = L3Book()
    pipe = FeaturePipeline(symbol="NQM6", book=book, bbo_ring=ring)

    book.add(1, "B", 100, 10)
    book.add(2, "B", 99, 8)
    book.add(3, "A", 103, 5)

    ring.update(960_000_000, 100, 103, 10, 5)

    book.delete(1)

    ring.update(980_000_000, 99, 103, 8, 5)

    pipe.on_event(mk_msg(action="N", side="N", size=0, ts=980_000_000))
    frame = pipe.flush()
    assert frame is not None

    assert frame.depth_exhausted_side == 0
    assert frame.depth_exhausted_side_stale == -1


def test_existing_features_unchanged_by_path_a() -> None:
    """Regression: adding depth_exhausted_side(_stale) must not change
    any existing FeatureFrame field for an identical event sequence.
    """
    pipe = FeaturePipeline(symbol="NQM6")
    pipe.on_event(mk_msg(action="A", side="B", size=10, ts=100_000_000,
                         order_id=1, price_ticks=100))
    pipe.on_event(mk_msg(action="A", side="A", size=5, ts=200_000_000,
                         order_id=2, price_ticks=103))
    pipe.on_event(mk_msg(action="T", side="B", size=2, ts=300_000_000,
                         order_id=0, price_ticks=103))
    frame = pipe.flush()
    assert frame is not None
    # Existing fields — same as test_bbo_reflects_end_of_bar_book_state
    assert frame.bid_ticks == 100
    assert frame.bid_size == 10
    assert frame.ask_ticks == 103
    assert frame.ask_size == 5
    assert frame.mid_ticks == 101.5
    assert frame.quoted_spread_ticks == 3
    assert frame.trade_count == 1
    assert frame.trade_volume == 2
    assert frame.buy_volume == 2
    # New fields present and defaulted-safely
    assert frame.depth_exhausted_side == 0
    assert frame.depth_exhausted_side_stale == 0
