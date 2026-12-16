"""§16.1: 'A' on bid → POSITIVE ofi (passive bid build-up = bullish)."""
from v5.features.ofi import OfiAccumulator
from v5.tests._feature_helpers import mk_msg


def test_arrive_bid_is_positive_ofi():
    acc = OfiAccumulator()
    # 100 contracts arriving on bid in a single bar
    for i in range(10):
        acc.on_event(mk_msg(action="A", side="B", size=10,
                            ts=i * 1_000_000, order_id=i))
    bar = acc.force_flush()
    assert bar.arrive_bid == 100
    assert bar.arrive_ask == 0
    assert bar.cancel_bid == 0
    assert bar.fill_bid == 0
    assert bar.ofi_1s == 100  # positive = bullish
