"""§16.1 CRITICAL ASYMMETRY: 'F' on ask (resting ask filled by BUY
aggressor) → POSITIVE ofi (buy pressure realized).
"""
from v5.features.ofi import OfiAccumulator
from v5.tests._feature_helpers import mk_msg


def test_fill_ask_is_positive_ofi():
    acc = OfiAccumulator()
    for i in range(4):
        acc.on_event(mk_msg(action="F", side="A", size=25,
                            ts=i * 1_000_000, order_id=i))
    bar = acc.force_flush()
    assert bar.fill_ask == 100
    assert bar.cancel_ask == 0
    assert bar.arrive_ask == 0
    assert bar.ofi_1s == 100  # bullish: ask lifted by buy aggressor
