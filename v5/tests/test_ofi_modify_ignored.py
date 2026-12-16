"""§16.1: 'M' events contribute NOTHING to OFI (no aggressor info)."""
from v5.features.ofi import OfiAccumulator
from v5.tests._feature_helpers import mk_msg


def test_modify_does_not_contribute_to_ofi():
    acc = OfiAccumulator()
    for i in range(20):
        acc.on_event(mk_msg(action="M", side="B" if i % 2 == 0 else "A",
                            size=999, ts=i * 1_000_000, order_id=i + 1))
    bar = acc.force_flush()
    assert bar.arrive_bid == 0
    assert bar.cancel_bid == 0
    assert bar.fill_bid == 0
    assert bar.arrive_ask == 0
    assert bar.cancel_ask == 0
    assert bar.fill_ask == 0
    assert bar.ofi_1s == 0


def test_clear_and_none_actions_ignored():
    acc = OfiAccumulator()
    acc.on_event(mk_msg(action="R", side="N", size=0, ts=0))
    acc.on_event(mk_msg(action="N", side="N", size=42, ts=1_000_000))
    acc.on_event(mk_msg(action="T", side="B", size=10, ts=2_000_000))  # trade
    bar = acc.force_flush()
    assert bar.ofi_1s == 0
    assert bar.arrive_bid == bar.arrive_ask == 0
    assert bar.fill_bid == bar.fill_ask == 0
