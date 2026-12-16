"""Pipeline: emitted FeatureFrame BBO matches book state at bar-end
(after all bar's events applied, before next bar's first event).
"""
from v5.features.pipeline import FeaturePipeline
from v5.tests._feature_helpers import mk_msg


def test_bbo_reflects_end_of_bar_book_state():
    pipe = FeaturePipeline(symbol="NQM6")

    # Bar 0: bid arrives @100, ask arrives @103, then bid pulled
    pipe.on_event(mk_msg(action="A", side="B", size=10,
                         ts=100_000_000, order_id=1, price_ticks=100))
    pipe.on_event(mk_msg(action="A", side="A", size=5,
                         ts=200_000_000, order_id=2, price_ticks=103))
    # Cancel the bid
    pipe.on_event(mk_msg(action="C", side="B", size=0,
                         ts=300_000_000, order_id=1))

    # Add a new bid @ 101 — now best bid is 101
    pipe.on_event(mk_msg(action="A", side="B", size=7,
                         ts=400_000_000, order_id=3, price_ticks=101))

    # Roll into bar 1
    frame = pipe.on_event(mk_msg(action="A", side="A", size=99,
                                 ts=1_100_000_000, order_id=4,
                                 price_ticks=200))
    assert frame is not None
    # End-of-bar-0 BBO: best bid = 101 (size 7), best ask = 103 (size 5)
    assert frame.bid_ticks == 101
    assert frame.bid_size == 7
    assert frame.ask_ticks == 103
    assert frame.ask_size == 5
    assert frame.mid_ticks == 102.0
    assert frame.quoted_spread_ticks == 2


def test_bbo_none_when_one_side_empty():
    pipe = FeaturePipeline(symbol="NQM6")
    pipe.on_event(mk_msg(action="A", side="B", size=10,
                         ts=100_000_000, order_id=1, price_ticks=100))
    frame = pipe.flush()
    assert frame is not None
    assert frame.bid_ticks == 100
    assert frame.bid_size == 10
    assert frame.ask_ticks is None
    assert frame.ask_size == 0
    assert frame.mid_ticks is None
    assert frame.quoted_spread_ticks is None
    # imbalance computable from single-sided depth
    assert frame.book_imbalance == 1.0  # (10-0)/10
