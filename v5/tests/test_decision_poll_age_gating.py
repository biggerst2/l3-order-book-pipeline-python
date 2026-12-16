"""DecisionPollLoop: stale features → router gates correctly."""
from __future__ import annotations

from v5.exec.decision_poll import DecisionPollLoop, FeatureSourceBatch
from v5.exec.router_core import Router
from v5.tests._exec_helpers import FixedScorer, mk_config, mk_frame


def test_stale_feature_yields_max_age_gating():
    cfg = mk_config(entry_threshold=5.0, max_signal_age_ms=300)
    router = Router(cfg, FixedScorer(10.0))

    # One frame far back in time
    frame = mk_frame(ts_event_ns=1_000_000_000)  # 1s
    src = FeatureSourceBatch([frame])

    actions = []
    loop = DecisionPollLoop(
        feature_source=src, router=router,
        callback=lambda t, a: actions.append((t, a)),
    )

    # Run from 2s to 2.1s — every tick the frame is 1+ seconds old.
    n = loop.run_batch(2_000_000_000, 2_100_000_000)
    assert n == 2
    # All must be GATED(MAX_AGE)
    for t, a in actions:
        assert a.kind == "GATED"
        assert a.gated_reason == "MAX_AGE"


def test_no_feature_yields_no_feature_gating():
    cfg = mk_config(entry_threshold=5.0)
    router = Router(cfg, FixedScorer(10.0))
    src = FeatureSourceBatch([])

    actions = []
    loop = DecisionPollLoop(
        feature_source=src, router=router,
        callback=lambda t, a: actions.append((t, a)),
    )
    n = loop.run_batch(1_000_000_000, 1_100_000_000)
    assert n == 2
    for _, a in actions:
        assert a.kind == "GATED"
        assert a.gated_reason == "NO_FEATURE"
