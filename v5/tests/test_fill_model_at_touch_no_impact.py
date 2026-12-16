"""Fill model: small qty within depth → touch price (no impact)."""
from __future__ import annotations

from v5.book.bbo_ring import BboSnapshot
from v5.exec.fill_model import batch_fill


class _FixedBbo:
    def __init__(self, snap):
        self._snap = snap

    def bbo_at(self, t_ns):
        return self._snap


def test_buy_within_depth_fills_at_ask():
    snap = BboSnapshot(bid_ticks=100, ask_ticks=101,
                       bid_size=50, ask_size=100, ts_event_ns=999_000_000)
    res = batch_fill(side="BUY", qty=10, t_decision_ns=1_000_000_000,
                     book_state=_FixedBbo(snap))
    assert res is not None
    assert res.fill_ticks == 101
    assert res.touch_ticks == 101
    assert res.impact_ticks == 0
    assert res.excess_qty == 0


def test_sell_within_depth_fills_at_bid():
    snap = BboSnapshot(bid_ticks=100, ask_ticks=101,
                       bid_size=100, ask_size=50, ts_event_ns=999_000_000)
    res = batch_fill(side="SELL", qty=10, t_decision_ns=1_000_000_000,
                     book_state=_FixedBbo(snap))
    assert res is not None
    assert res.fill_ticks == 100
    assert res.impact_ticks == 0


def test_exactly_at_depth_no_impact():
    snap = BboSnapshot(bid_ticks=100, ask_ticks=101,
                       bid_size=50, ask_size=50, ts_event_ns=999_000_000)
    res = batch_fill(side="BUY", qty=50, t_decision_ns=1_000_000_000,
                     book_state=_FixedBbo(snap))
    assert res.fill_ticks == 101
    assert res.excess_qty == 0


def test_returns_none_when_no_bbo():
    class _Nil:
        def bbo_at(self, t):
            return None
    res = batch_fill(side="BUY", qty=10, t_decision_ns=1_000_000_000,
                     book_state=_Nil())
    assert res is None


def test_returns_none_when_touch_missing():
    snap = BboSnapshot(bid_ticks=100, ask_ticks=None,
                       bid_size=10, ask_size=0, ts_event_ns=999_000_000)
    res = batch_fill(side="BUY", qty=10, t_decision_ns=1_000_000_000,
                     book_state=_FixedBbo(snap))
    assert res is None
