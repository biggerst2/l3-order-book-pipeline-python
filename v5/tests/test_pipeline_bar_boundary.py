"""Pipeline emits on second-rollover; new bar starts clean."""
from v5.features.pipeline import FeaturePipeline
from v5.tests._feature_helpers import mk_msg


def test_emit_on_rollover_and_new_bar_clean():
    pipe = FeaturePipeline(symbol="NQM6")

    # Bar 0: build a book
    pipe.on_event(mk_msg(action="A", side="B", size=10,
                         ts=500_000_000, order_id=1, price_ticks=100))
    pipe.on_event(mk_msg(action="A", side="A", size=10,
                         ts=600_000_000, order_id=2, price_ticks=102))

    # First event of bar 1 — emits bar 0
    frame0 = pipe.on_event(mk_msg(action="A", side="B", size=5,
                                  ts=1_200_000_000, order_id=3,
                                  price_ticks=100))
    assert frame0 is not None
    assert frame0.ts_event_ns == 0
    assert frame0.arrive_bid == 10
    assert frame0.arrive_ask == 10
    assert frame0.n_events == 2  # only bar-0 events

    # No emission for second event of bar 1 (same bucket)
    res = pipe.on_event(mk_msg(action="C", side="A", size=10,
                               ts=1_500_000_000, order_id=2,
                               price_ticks=102))
    assert res is None

    # Flush bar 1
    frame1 = pipe.flush()
    assert frame1 is not None
    assert frame1.ts_event_ns == 1_000_000_000
    assert frame1.arrive_bid == 5
    assert frame1.cancel_ask == 10
    # bar 1 had 2 events (the rollover event + cancel)
    assert frame1.n_events == 2
    # OFI clean — no spillover from bar 0
    assert frame1.arrive_ask == 0
    assert frame1.cancel_bid == 0
    assert frame1.fill_bid == 0
    assert frame1.fill_ask == 0
