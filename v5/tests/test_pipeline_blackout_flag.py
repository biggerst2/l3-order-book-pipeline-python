"""Pipeline: any F_PUBLISHER_SPECIFIC in a bar → in_blackout=True."""
from v5.features.pipeline import FeaturePipeline
from v5.translator.mbo_msg import F_PUBLISHER_SPECIFIC
from v5.tests._feature_helpers import mk_msg


def test_any_blackout_flag_sets_bar_in_blackout():
    pipe = FeaturePipeline(symbol="NQM6")
    pipe.on_event(mk_msg(action="A", side="B", size=1,
                         ts=10_000_000, order_id=1, price_ticks=100))
    # Mid-bar blackout signal
    pipe.on_event(mk_msg(action="A", side="A", size=1,
                         ts=20_000_000, order_id=2, price_ticks=102,
                         flags=F_PUBLISHER_SPECIFIC))
    pipe.on_event(mk_msg(action="A", side="B", size=1,
                         ts=30_000_000, order_id=3, price_ticks=99))

    frame = pipe.flush()
    assert frame is not None
    assert frame.in_blackout is True


def test_clean_bar_no_blackout():
    pipe = FeaturePipeline(symbol="NQM6")
    pipe.on_event(mk_msg(action="A", side="B", size=1,
                         ts=10_000_000, order_id=1, price_ticks=100))
    frame = pipe.flush()
    assert frame is not None
    assert frame.in_blackout is False


def test_blackout_does_not_leak_to_next_bar():
    pipe = FeaturePipeline(symbol="NQM6")
    pipe.on_event(mk_msg(action="A", side="B", size=1,
                         ts=10_000_000, order_id=1, price_ticks=100,
                         flags=F_PUBLISHER_SPECIFIC))
    # rollover
    pipe.on_event(mk_msg(action="A", side="A", size=1,
                         ts=1_100_000_000, order_id=2, price_ticks=102))
    f1 = pipe.flush()
    assert f1 is not None
    assert f1.in_blackout is False  # bar 1 had no blackout-flagged event
