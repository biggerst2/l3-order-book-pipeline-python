"""force_flush emits in-flight bar and resets accumulator to unstarted."""
from v5.features.ofi import OfiAccumulator
from v5.tests._feature_helpers import mk_msg


def test_force_flush_resets_to_unstarted():
    acc = OfiAccumulator()
    acc.on_event(mk_msg(action="A", side="B", size=7, ts=500_000_000, order_id=1))
    bar1 = acc.force_flush()
    assert bar1.arrive_bid == 7
    assert bar1.ofi_1s == 7

    # After flush, next event seeds a fresh bar
    acc.on_event(mk_msg(action="A", side="A", size=3,
                        ts=2_500_000_000, order_id=2))
    bar2 = acc.force_flush()
    assert bar2.bar_start_ns == 2_000_000_000  # floor of 2.5s
    assert bar2.arrive_ask == 3
    assert bar2.arrive_bid == 0  # state was reset
    assert bar2.ofi_1s == -3


def test_force_flush_on_empty_accumulator_does_not_crash():
    acc = OfiAccumulator()
    bar = acc.force_flush()
    assert bar.arrive_bid == 0
    assert bar.ofi_1s == 0
