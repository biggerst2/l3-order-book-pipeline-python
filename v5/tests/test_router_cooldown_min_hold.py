"""Router post-entry min_hold cooldown — must HOLD until min_hold_ms elapsed."""
from __future__ import annotations

from v5.exec.router_core import RouterState, apply_action, evaluate
from v5.tests._exec_helpers import FixedScorer, mk_config, mk_frame


def test_cooldown_holds_until_min_hold_elapsed():
    cfg = mk_config(entry_threshold=5.0, exit_threshold=3.0, min_hold_ms=60_000)
    state = RouterState()
    t0 = 1_000_000_000_000
    # Enter long
    a0 = evaluate(mk_frame(ts_event_ns=t0), t0, state, cfg, FixedScorer(10.0))
    assert a0.kind == "ENTRY" and a0.direction == +1
    state = apply_action(state, a0)

    # 30s later: still in-position, same-direction score; should HOLD.
    t1 = t0 + 30 * 1_000_000_000
    a1 = evaluate(mk_frame(ts_event_ns=t1), t1, state, cfg, FixedScorer(8.0))
    assert a1.kind == "HOLD"
    assert state.position == +1


def test_post_entry_signal_reversal_below_exit_threshold_holds():
    """Within min_hold, signal flips weakly (|score| < exit_threshold) →
    no exit; we hold."""
    cfg = mk_config(entry_threshold=5.0, exit_threshold=3.0, min_hold_ms=60_000)
    state = RouterState()
    t0 = 1_000_000_000_000
    state = apply_action(state, evaluate(
        mk_frame(ts_event_ns=t0), t0, state, cfg, FixedScorer(10.0)))

    # 1s later, weak negative score (|score|=1 < exit_threshold=3)
    t1 = t0 + 1_000_000_000
    a1 = evaluate(mk_frame(ts_event_ns=t1), t1, state, cfg, FixedScorer(-1.0))
    assert a1.kind == "HOLD"


def test_min_hold_then_signal_reversal_triggers_exit():
    """After min_hold elapsed, a flipped signal triggers time-based exit
    (even at small magnitude, per §9 'time-based OR signal-reversal')."""
    cfg = mk_config(entry_threshold=5.0, exit_threshold=3.0, min_hold_ms=60_000)
    state = RouterState()
    t0 = 1_000_000_000_000
    state = apply_action(state, evaluate(
        mk_frame(ts_event_ns=t0), t0, state, cfg, FixedScorer(10.0)))

    # 61s later, weak negative score — time exit fires
    t1 = t0 + 61 * 1_000_000_000
    a1 = evaluate(mk_frame(ts_event_ns=t1), t1, state, cfg, FixedScorer(-1.0))
    # Not a flip (magnitude below entry_threshold), but time exit fires.
    assert a1.kind == "EXIT"
    assert a1.direction == -1  # exit a long
