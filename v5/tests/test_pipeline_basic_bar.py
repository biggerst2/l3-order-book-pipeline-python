"""Pipeline: feed a small MboMsg sequence; verify FeatureFrame fields."""
from v5.features.pipeline import FeaturePipeline
from v5.tests._feature_helpers import mk_msg


def test_basic_bar_assembles_l1_and_ofi():
    pipe = FeaturePipeline(symbol="NQM6")

    # Bar 0: seed book with bid @ 100 (size 10), ask @ 102 (size 5)
    pipe.on_event(mk_msg(action="A", side="B", size=10,
                         ts=100_000_000, order_id=1, price_ticks=100))
    pipe.on_event(mk_msg(action="A", side="A", size=5,
                         ts=200_000_000, order_id=2, price_ticks=102))
    pipe.on_event(mk_msg(action="A", side="B", size=4,
                         ts=300_000_000, order_id=3, price_ticks=100))

    # Crossing into bar 1 — emits the bar-0 frame
    frame = pipe.on_event(mk_msg(action="A", side="B", size=1,
                                 ts=1_100_000_000, order_id=4,
                                 price_ticks=100))
    assert frame is not None
    assert frame.symbol == "NQM6"
    assert frame.ts_event_ns == 0
    assert frame.bid_ticks == 100
    assert frame.ask_ticks == 102
    assert frame.bid_size == 14  # 10 + 4 at price 100
    assert frame.ask_size == 5
    assert frame.mid_ticks == 101.0
    assert frame.quoted_spread_ticks == 2
    # imbalance = (14 - 5) / 19
    assert abs(frame.book_imbalance - (14 - 5) / 19) < 1e-12
    assert frame.arrive_bid == 14
    assert frame.arrive_ask == 5
    assert frame.ofi_1s == 14 - 5
    assert frame.trade_count == 0
    assert frame.in_blackout is False
    assert frame.n_events == 3  # 3 events in bar 0 (the 4th started bar 1)
