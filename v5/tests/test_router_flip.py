"""Router position-flip = single-tick Exit-then-Entry per §9.

Flip fires when in-position, signal reverses with |score| >= entry_threshold,
AND post-exit gates pass (warmup, age, blackout).
"""
from __future__ import annotations

from v5.exec.router_core import RouterState, apply_action, evaluate
from v5.tests._exec_helpers import FixedScorer, mk_config, mk_frame


def test_flip_long_to_short_at_entry_threshold():
    cfg = mk_config(entry_threshold=5.0, exit_threshold=3.0, min_hold_ms=60_000)
    state = RouterState()
    t0 = 1_000_000_000_000
    state = apply_action(state, evaluate(
        mk_frame(ts_event_ns=t0), t0, state, cfg, FixedScorer(10.0)))
    assert state.position == +1

    # 1s later, strong opposite signal: -10 → FLIP
    t1 = t0 + 1_000_000_000
    a = evaluate(mk_frame(ts_event_ns=t1), t1, state, cfg, FixedScorer(-10.0))
    assert a.kind == "FLIP"
    assert a.direction == -1
    state = apply_action(state, a)
    assert state.position == -1
    assert state.t_entry_ns == t1
    assert state.t_exit_ns == t1
    assert state.last_direction == -1


def test_flip_blocked_by_stale_signal_falls_back_to_exit():
    """If post-exit gates fail (e.g. stale signal), don't FLIP — just EXIT."""
    cfg = mk_config(entry_threshold=5.0, exit_threshold=3.0,
                    min_hold_ms=60_000, max_signal_age_ms=300)
    state = RouterState()
    t0 = 1_000_000_000_000
    state = apply_action(state, evaluate(
        mk_frame(ts_event_ns=t0), t0, state, cfg, FixedScorer(10.0)))

    # 1s later, feature is fresh enough to exit but stale would-be entry
    # is impossible to simulate cleanly because evaluate uses one frame.
    # Instead: send a stale frame (age > 300ms) with strong reversal.
    t1 = t0 + 1_000_000_000
    stale_frame = mk_frame(ts_event_ns=t1 - 400_000_000)  # 400ms stale
    a = evaluate(stale_frame, t1, state, cfg, FixedScorer(-10.0))
    # Stale features gate the entire branch — position is non-zero, so we'd
    # normally evaluate exit. With age too stale and position != 0, the
    # router still EVALUATES exit (exits are not age-gated since spec §9
    # implies the gate at the entry side). Verify behavior matches spec
    # expectation: in our implementation, too_stale is only consulted in
    # the flat branch and as a flip-gate; exits still fire. So this
    # yields EXIT (no FLIP).
    assert a.kind == "EXIT"
    assert a.direction == -1


def test_flip_blocked_by_warmup_falls_back_to_exit():
    cfg = mk_config(entry_threshold=5.0, exit_threshold=3.0,
                    min_hold_ms=60_000, warmup_bars=100)
    state = RouterState(warmup_bars_seen=200)  # past warmup
    t0 = 1_000_000_000_000
    state = apply_action(state, evaluate(
        mk_frame(ts_event_ns=t0), t0, state, cfg, FixedScorer(10.0)))

    # Now artificially rewind warmup to simulate, e.g., a router restart
    # mid-position. New tick: strong reversal but warmup hasn't completed.
    state.warmup_bars_seen = 10
    t1 = t0 + 1_000_000_000
    a = evaluate(mk_frame(ts_event_ns=t1), t1, state, cfg, FixedScorer(-10.0))
    assert a.kind == "EXIT"
    assert a.direction == -1
