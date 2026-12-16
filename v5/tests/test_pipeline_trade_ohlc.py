"""Pipeline: trade events build OHLC correctly within a bar."""
from v5.features.pipeline import FeaturePipeline
from v5.tests._feature_helpers import mk_msg


def test_trade_ohlc_open_high_low_close():
    pipe = FeaturePipeline(symbol="NQM6")

    # Seed book so BBO has something
    pipe.on_event(mk_msg(action="A", side="B", size=10,
                         ts=10_000_000, order_id=1, price_ticks=100))
    pipe.on_event(mk_msg(action="A", side="A", size=10,
                         ts=20_000_000, order_id=2, price_ticks=102))

    # Trades in bar 0 — prices: 101, 103, 99, 102
    pipe.on_event(mk_msg(action="T", side="B", size=1,
                         ts=100_000_000, price_ticks=101))
    pipe.on_event(mk_msg(action="T", side="A", size=2,
                         ts=200_000_000, price_ticks=103))
    pipe.on_event(mk_msg(action="T", side="B", size=3,
                         ts=300_000_000, price_ticks=99))
    pipe.on_event(mk_msg(action="T", side="N", size=4,
                         ts=400_000_000, price_ticks=102))

    frame = pipe.flush()
    assert frame is not None
    assert frame.trade_count == 4
    assert frame.trade_volume == 10
    assert frame.open_ticks == 101
    assert frame.high_ticks == 103
    assert frame.low_ticks == 99
    assert frame.close_ticks == 102


def test_no_trades_yields_none_ohlc():
    pipe = FeaturePipeline(symbol="NQM6")
    pipe.on_event(mk_msg(action="A", side="B", size=1,
                         ts=10_000_000, order_id=1, price_ticks=100))
    frame = pipe.flush()
    assert frame is not None
    assert frame.trade_count == 0
    assert frame.trade_volume == 0
    assert frame.open_ticks is None
    assert frame.high_ticks is None
    assert frame.low_ticks is None
    assert frame.close_ticks is None
