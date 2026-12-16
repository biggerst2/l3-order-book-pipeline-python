"""§16.1: 'C' on bid → NEGATIVE ofi (genuine passive bid pulled = bearish)."""
from v5.features.ofi import OfiAccumulator
from v5.tests._feature_helpers import mk_msg


def test_cancel_bid_is_negative_ofi():
    acc = OfiAccumulator()
    for i in range(5):
        acc.on_event(mk_msg(action="C", side="B", size=20,
                            ts=i * 1_000_000, order_id=i))
    bar = acc.force_flush()
    assert bar.cancel_bid == 100
    assert bar.fill_bid == 0
    assert bar.arrive_bid == 0
    assert bar.ofi_1s == -100
