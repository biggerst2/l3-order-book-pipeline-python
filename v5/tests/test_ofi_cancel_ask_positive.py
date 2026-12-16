"""§16.1: 'C' on ask → POSITIVE ofi (passive ask pulled = bullish)."""
from v5.features.ofi import OfiAccumulator
from v5.tests._feature_helpers import mk_msg


def test_cancel_ask_is_positive_ofi():
    acc = OfiAccumulator()
    for i in range(5):
        acc.on_event(mk_msg(action="C", side="A", size=20,
                            ts=i * 1_000_000, order_id=i))
    bar = acc.force_flush()
    assert bar.cancel_ask == 100
    assert bar.fill_ask == 0
    assert bar.arrive_ask == 0
    assert bar.ofi_1s == 100
