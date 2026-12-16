"""Router time-based exit per §9.

Exit = time-based (min_hold_ms elapsed AND signal-reversal) OR
signal-reversal at exit_threshold magnitude. Whichever first.
"""
from __future__ import annotations

from v5.exec.router_core import RouterState, apply_action, evaluate
from v5.tests._exec_helpers import FixedScorer, mk_config, mk_frame


def test_time_exit_after_min_hold_with_weak_reversal():
    cfg = mk_config(entry_threshold=5.0, exit_threshold=3.0, min_hold_ms=60_000)
    state = RouterState()
    t0 = 1_000_000_000_000
    state = apply_action(state, evaluate(
        mk_frame(ts_event_ns=t0), t0, state, cfg, FixedScorer(10.0)))
    # 61s later — past min_hold; weak reversal (|score|=0.5 < exit_threshold)
    t1 = t0 + 61 * 1_000_000_000
    a = evaluate(mk_frame(ts_event_ns=t1), t1, state, cfg, FixedScorer(-0.5))
    assert a.kind == "EXIT"
    assert a.direction == -1


def test_no_exit_when_signal_stays_same_direction_past_min_hold():
    cfg = mk_config(entry_threshold=5.0, exit_threshold=3.0, min_hold_ms=60_000)
    state = RouterState()
    t0 = 1_000_000_000_000
    state = apply_action(state, evaluate(
        mk_frame(ts_event_ns=t0), t0, state, cfg, FixedScorer(10.0)))
    # 120s later — signal still bullish: HOLD
    t1 = t0 + 120 * 1_000_000_000
    a = evaluate(mk_frame(ts_event_ns=t1), t1, state, cfg, FixedScorer(8.0))
    assert a.kind == "HOLD"
