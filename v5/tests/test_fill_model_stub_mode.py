"""Fill model: slippage_stub=True returns touch (no impact term).

Used during Phase 0 until live data calibrates DEPTH_DECAY_CONTRACTS.
"""
from __future__ import annotations

from v5.book.bbo_ring import BboSnapshot
from v5.exec.fill_model import batch_fill


class _FixedBbo:
    def __init__(self, snap):
        self._snap = snap

    def bbo_at(self, t_ns):
        return self._snap


def test_stub_mode_returns_touch_even_with_large_excess():
    # Without stub: excess=50 → impact +1. With stub: impact 0.
    snap = BboSnapshot(bid_ticks=100, ask_ticks=101,
                       bid_size=20, ask_size=20, ts_event_ns=999_000_000)
    res = batch_fill(side="BUY", qty=70, t_decision_ns=1_000_000_000,
                     book_state=_FixedBbo(snap), slippage_stub=True)
    assert res.fill_ticks == 101
    assert res.impact_ticks == 0
    # excess_qty is still reported for diagnostics
    assert res.excess_qty == 50


def test_stub_mode_sell():
    snap = BboSnapshot(bid_ticks=100, ask_ticks=101,
                       bid_size=10, ask_size=10, ts_event_ns=999_000_000)
    res = batch_fill(side="SELL", qty=200, t_decision_ns=1_000_000_000,
                     book_state=_FixedBbo(snap), slippage_stub=True)
    assert res.fill_ticks == 100
    assert res.impact_ticks == 0
