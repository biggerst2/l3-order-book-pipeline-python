"""§16.1: 'A' on ask → NEGATIVE ofi (passive ask build-up = bearish)."""
from v5.features.ofi import OfiAccumulator
from v5.tests._feature_helpers import mk_msg


def test_arrive_ask_is_negative_ofi():
    acc = OfiAccumulator()
    for i in range(10):
        acc.on_event(mk_msg(action="A", side="A", size=10,
                            ts=i * 1_000_000, order_id=i))
    bar = acc.force_flush()
    assert bar.arrive_ask == 100
    assert bar.arrive_bid == 0
    assert bar.ofi_1s == -100
