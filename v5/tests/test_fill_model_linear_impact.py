"""Fill model: large qty > depth → touch + ceil(excess / DEPTH_DECAY) ticks."""
from __future__ import annotations

from v5.book.bbo_ring import BboSnapshot
from v5.exec.fill_model import (
    DEPTH_DECAY_CONTRACTS_DEFAULT,
    batch_fill,
)


class _FixedBbo:
    def __init__(self, snap):
        self._snap = snap

    def bbo_at(self, t_ns):
        return self._snap


def test_buy_above_depth_one_tick_impact():
    # depth=20, qty=70, excess=50 → ceil(50/50)=1 tick impact above ask=101
    snap = BboSnapshot(bid_ticks=100, ask_ticks=101,
                       bid_size=20, ask_size=20, ts_event_ns=999_000_000)
    res = batch_fill(side="BUY", qty=70, t_decision_ns=1_000_000_000,
                     book_state=_FixedBbo(snap))
    assert res is not None
    assert res.touch_ticks == 101
    assert res.excess_qty == 50
    assert res.impact_ticks == +1
    assert res.fill_ticks == 102


def test_sell_above_depth_two_ticks_impact():
    # depth=20, qty=120, excess=100 → ceil(100/50)=2 ticks BELOW bid=100
    snap = BboSnapshot(bid_ticks=100, ask_ticks=101,
                       bid_size=20, ask_size=20, ts_event_ns=999_000_000)
    res = batch_fill(side="SELL", qty=120, t_decision_ns=1_000_000_000,
                     book_state=_FixedBbo(snap))
    assert res is not None
    assert res.touch_ticks == 100
    assert res.excess_qty == 100
    assert res.impact_ticks == -2
    assert res.fill_ticks == 98


def test_ceil_at_partial_decay_unit():
    # qty=21, depth=20 → excess=1 → ceil(1/50)=1 (any excess → 1 tick)
    snap = BboSnapshot(bid_ticks=100, ask_ticks=101,
                       bid_size=20, ask_size=20, ts_event_ns=999_000_000)
    res = batch_fill(side="BUY", qty=21, t_decision_ns=1_000_000_000,
                     book_state=_FixedBbo(snap))
    assert res.impact_ticks == +1
    assert res.fill_ticks == 102


def test_custom_depth_decay():
    # Override to 25 contracts/tick — excess=50 → 2 ticks
    snap = BboSnapshot(bid_ticks=100, ask_ticks=101,
                       bid_size=20, ask_size=20, ts_event_ns=999_000_000)
    res = batch_fill(side="BUY", qty=70, t_decision_ns=1_000_000_000,
                     book_state=_FixedBbo(snap),
                     depth_decay_contracts=25)
    assert res.impact_ticks == +2
    assert res.fill_ticks == 103


def test_default_depth_decay_is_50_per_spec():
    assert DEPTH_DECAY_CONTRACTS_DEFAULT == 50
