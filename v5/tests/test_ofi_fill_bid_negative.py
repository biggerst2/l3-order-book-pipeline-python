"""§16.1 CRITICAL ASYMMETRY: 'F' on bid (resting bid filled by SELL
aggressor) → NEGATIVE ofi (sell pressure realized).

This is the V4-bug #14 fix verification: V4 collapsed fills into the
cancel bucket. V5 must separate them so the sign convention works.
"""
from v5.features.ofi import OfiAccumulator
from v5.tests._feature_helpers import mk_msg


def test_fill_bid_is_negative_ofi():
    acc = OfiAccumulator()
    for i in range(4):
        acc.on_event(mk_msg(action="F", side="B", size=25,
                            ts=i * 1_000_000, order_id=i))
    bar = acc.force_flush()
    assert bar.fill_bid == 100
    assert bar.cancel_bid == 0  # MUST be in fill bucket, not cancel
    assert bar.arrive_bid == 0
    assert bar.ofi_1s == -100  # bearish: bid lifted by sell aggressor
