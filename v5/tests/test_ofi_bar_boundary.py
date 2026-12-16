"""1-second bar boundary: events on different sides of the second
boundary land in different OFI bars.
"""
from v5.features.ofi import OfiAccumulator
from v5.tests._feature_helpers import mk_msg


def test_events_split_at_second_boundary():
    acc = OfiAccumulator()
    # Event 1: ts = 999 ms (bar 0)
    e1 = mk_msg(action="A", side="B", size=10, ts=999_000_000, order_id=1)
    # Event 2: ts = 1001 ms (bar 1, 1_000_000_000 ns)
    e2 = mk_msg(action="A", side="A", size=20, ts=1_001_000_000, order_id=2)

    r1 = acc.on_event(e1)
    assert r1 is None  # first event seeds, no prior bar

    r2 = acc.on_event(e2)
    assert r2 is not None
    # The emitted bar is bar 0 (start_ns = 0, since 999ms // 1s = 0)
    assert r2.bar_start_ns == 0
    assert r2.arrive_bid == 10
    assert r2.arrive_ask == 0
    assert r2.ofi_1s == 10

    # Now in bar 1
    final = acc.force_flush()
    assert final.bar_start_ns == 1_000_000_000
    assert final.arrive_bid == 0
    assert final.arrive_ask == 20
    assert final.ofi_1s == -20


def test_two_events_in_same_bar_no_emission():
    acc = OfiAccumulator()
    e1 = mk_msg(action="A", side="B", size=5, ts=100_000_000, order_id=1)
    e2 = mk_msg(action="A", side="B", size=15, ts=900_000_000, order_id=2)
    assert acc.on_event(e1) is None
    assert acc.on_event(e2) is None  # both in bar 0
    bar = acc.force_flush()
    assert bar.arrive_bid == 20
