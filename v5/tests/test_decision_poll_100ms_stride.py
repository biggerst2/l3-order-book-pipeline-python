"""DecisionPollLoop batch iterates at 100 ms increments."""
from __future__ import annotations

from v5.exec.decision_poll import DecisionPollLoop, FeatureSourceBatch
from v5.exec.router_core import Router
from v5.tests._exec_helpers import FixedScorer, mk_config, mk_frame


def test_batch_loop_100ms_stride_default():
    cfg = mk_config(entry_threshold=100.0)  # never fires; we just count
    router = Router(cfg, FixedScorer(0.0))
    src = FeatureSourceBatch([])

    ticks = []
    loop = DecisionPollLoop(
        feature_source=src, router=router,
        callback=lambda t, a: ticks.append(t),
    )

    t_start = 1_000_000_000_000
    t_end = t_start + 1_000_000_000  # 1 second window → 11 ticks (inclusive)
    n = loop.run_batch(t_start, t_end)
    assert n == 11
    assert ticks[0] == t_start
    assert ticks[-1] == t_start + 1_000_000_000
    # Stride exactly 100ms
    for i in range(1, len(ticks)):
        assert ticks[i] - ticks[i - 1] == 100_000_000


def test_batch_loop_empty_window():
    cfg = mk_config(entry_threshold=5.0)
    router = Router(cfg, FixedScorer(0.0))
    src = FeatureSourceBatch([])
    loop = DecisionPollLoop(
        feature_source=src, router=router, callback=lambda t, a: None,
    )
    # t_end < t_start
    assert loop.run_batch(100, 50) == 0


def test_batch_custom_poll_interval():
    cfg = mk_config(entry_threshold=100.0)
    router = Router(cfg, FixedScorer(0.0))
    src = FeatureSourceBatch([])
    n_collected = []
    loop = DecisionPollLoop(
        feature_source=src, router=router,
        callback=lambda t, a: n_collected.append(t),
        poll_interval_ns=50_000_000,  # 50ms
    )
    t0 = 0
    t1 = 500_000_000  # 0.5s
    n = loop.run_batch(t0, t1)
    assert n == 11  # 0, 50ms, 100ms, ..., 500ms inclusive
