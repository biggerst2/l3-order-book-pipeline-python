"""Router post-exit re-entry cooldown.

§7: After exit at t_exit, no new entry in SAME direction until
t_exit + reentry_cooldown_ms. Opposite direction allowed immediately.
"""
from __future__ import annotations

from v5.exec.router_core import RouterState, apply_action, evaluate
from v5.tests._exec_helpers import FixedScorer, mk_config, mk_frame


def _enter_then_exit_long(cfg):
    state = RouterState()
    t0 = 1_000_000_000_000
    state = apply_action(state, evaluate(
        mk_frame(ts_event_ns=t0), t0, state, cfg, FixedScorer(10.0)))
    # 61s later: strong reversal → flip OR exit. Use weak reversal
    # to force a clean EXIT (not FLIP).
    t1 = t0 + 61 * 1_000_000_000
    a1 = evaluate(mk_frame(ts_event_ns=t1), t1, state, cfg, FixedScorer(-2.0))
    assert a1.kind == "EXIT"
    state = apply_action(state, a1)
    return state, t1


def test_reentry_same_direction_blocked_during_cooldown():
    cfg = mk_config(entry_threshold=5.0, exit_threshold=3.0,
                    min_hold_ms=60_000, reentry_cooldown_ms=30_000)
    state, t_exit = _enter_then_exit_long(cfg)
    # 10s after exit, want to re-enter LONG (same direction as last entry).
    t2 = t_exit + 10 * 1_000_000_000
    a2 = evaluate(mk_frame(ts_event_ns=t2), t2, state, cfg, FixedScorer(10.0))
    assert a2.kind == "GATED"
    assert a2.gated_reason == "REENTRY"


def test_reentry_opposite_direction_allowed_immediately():
    cfg = mk_config(entry_threshold=5.0, exit_threshold=3.0,
                    min_hold_ms=60_000, reentry_cooldown_ms=30_000)
    state, t_exit = _enter_then_exit_long(cfg)
    # 1s after exit, want to enter SHORT (opposite of prior long).
    t2 = t_exit + 1_000_000_000
    a2 = evaluate(mk_frame(ts_event_ns=t2), t2, state, cfg, FixedScorer(-10.0))
    assert a2.kind == "ENTRY"
    assert a2.direction == -1


def test_reentry_same_direction_allowed_after_cooldown():
    cfg = mk_config(entry_threshold=5.0, exit_threshold=3.0,
                    min_hold_ms=60_000, reentry_cooldown_ms=30_000)
    state, t_exit = _enter_then_exit_long(cfg)
    t2 = t_exit + 31 * 1_000_000_000
    a2 = evaluate(mk_frame(ts_event_ns=t2), t2, state, cfg, FixedScorer(10.0))
    assert a2.kind == "ENTRY"
    assert a2.direction == +1
