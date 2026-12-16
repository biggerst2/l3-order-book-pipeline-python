"""Pipeline: T events split by aggressor side correctly.

side='B' → BUY aggressor → buy_volume
side='A' → SELL aggressor → sell_volume
side='N' → ambiguous → counted in trade_volume but NOT in buy/sell split
"""
from v5.features.pipeline import FeaturePipeline
from v5.tests._feature_helpers import mk_msg


def test_buy_sell_split_by_aggressor():
    pipe = FeaturePipeline(symbol="NQM6")
    pipe.on_event(mk_msg(action="T", side="B", size=10,
                         ts=10_000_000, price_ticks=100))
    pipe.on_event(mk_msg(action="T", side="A", size=4,
                         ts=20_000_000, price_ticks=100))
    pipe.on_event(mk_msg(action="T", side="B", size=6,
                         ts=30_000_000, price_ticks=100))
    pipe.on_event(mk_msg(action="T", side="N", size=99,
                         ts=40_000_000, price_ticks=100))

    frame = pipe.flush()
    assert frame is not None
    assert frame.trade_count == 4
    assert frame.trade_volume == 10 + 4 + 6 + 99
    assert frame.buy_volume == 16
    assert frame.sell_volume == 4
    assert frame.trade_delta == 16 - 4   # ambiguous excluded from delta
