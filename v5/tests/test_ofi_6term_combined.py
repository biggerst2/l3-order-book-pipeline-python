"""Per-term-vs-formula 9-mönster verification.

Two independent paths for ofi_1s in a mixed-event bar:
  Path A: feed all 6 term types through the accumulator and read ofi_1s
  Path B: compute the canonical formula directly from the term counters

Both MUST agree. If they ever disagree the §16.1 contract is broken.
"""
from v5.features.ofi import OfiAccumulator
from v5.tests._feature_helpers import mk_msg


def test_combined_6term_formula_matches():
    acc = OfiAccumulator()
    # Synthetic 1-second bar mixing all 6 buckets + ignored 'M', 'R', 'N'
    events = [
        ("A", "B", 50),    # arrive_bid
        ("A", "B", 30),
        ("A", "A", 70),    # arrive_ask
        ("C", "B", 20),    # cancel_bid
        ("C", "A", 15),    # cancel_ask
        ("C", "A", 5),
        ("F", "B", 40),    # fill_bid (bearish)
        ("F", "A", 25),    # fill_ask (bullish)
        ("F", "A", 35),
        ("M", "B", 99),    # ignored
        ("R", "N", 0),     # ignored
        ("N", "N", 0),     # ignored
    ]
    for i, (a, s, sz) in enumerate(events):
        acc.on_event(mk_msg(action=a, side=s, size=sz,
                            ts=i * 1_000_000, order_id=i + 1))
    bar = acc.force_flush()

    # Path A — accumulator's own ofi_1s
    ofi_a = bar.ofi_1s

    # Path B — independent formula
    ofi_b = (bar.arrive_bid - bar.cancel_bid - bar.fill_bid) \
          - (bar.arrive_ask - bar.cancel_ask - bar.fill_ask)
    assert ofi_a == ofi_b

    # Concrete numbers — sanity
    assert bar.arrive_bid == 80
    assert bar.arrive_ask == 70
    assert bar.cancel_bid == 20
    assert bar.cancel_ask == 20
    assert bar.fill_bid == 40
    assert bar.fill_ask == 60
    # (80 - 20 - 40) - (70 - 20 - 60) = 20 - (-10) = 30
    assert ofi_a == 30
