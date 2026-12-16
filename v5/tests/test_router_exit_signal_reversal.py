"""Router signal-reversal exit per §9.

Signal-reversal: sign(score) != sign(position) AND |score| >= exit_threshold.
Fires even before min_hold elapses.
"""
from __future__ import annotations

from v5.exec.router_core import RouterState, apply_action, evaluate
from v5.tests._exec_helpers import FixedScorer, mk_config, mk_frame


def test_signal_reversal_at_exit_threshold_within_min_hold():
    """Within min_hold, a strong opposite-sign signal at exit_threshold
    triggers signal-reversal exit (no FLIP because |score| < entry_threshold)."""
    cfg = mk_config(entry_threshold=5.0, exit_threshold=3.0, min_hold_ms=60_000)
    state = RouterState()
    t0 = 1_000_000_000_000
    state = apply_action(state, evaluate(
        mk_frame(ts_event_ns=t0), t0, state, cfg, FixedScorer(10.0)))
    # 1s later, signal reversal at exit_threshold (3.0 < 5.0 entry_threshold)
    t1 = t0 + 1_000_000_000
    a = evaluate(mk_frame(ts_event_ns=t1), t1, state, cfg, FixedScorer(-3.5))
    assert a.kind == "EXIT"
    assert a.direction == -1  # closing long


def test_signal_reversal_below_exit_threshold_holds_inside_min_hold():
    cfg = mk_config(entry_threshold=5.0, exit_threshold=3.0, min_hold_ms=60_000)
    state = RouterState()
    t0 = 1_000_000_000_000
    state = apply_action(state, evaluate(
        mk_frame(ts_event_ns=t0), t0, state, cfg, FixedScorer(10.0)))
    t1 = t0 + 1_000_000_000
    a = evaluate(mk_frame(ts_event_ns=t1), t1, state, cfg, FixedScorer(-2.0))
    assert a.kind == "HOLD"
