"""Router max_signal_age gating per §8.

age_ns = t_ns - features.ts_event_ns
If age > max_signal_age_ms * 1e6 → GATED(MAX_AGE).
"""
from __future__ import annotations

from v5.exec.router_core import RouterState, evaluate
from v5.tests._exec_helpers import FixedScorer, mk_config, mk_frame


def test_fresh_feature_passes_age_gate():
    cfg = mk_config(entry_threshold=5.0, max_signal_age_ms=300)
    state = RouterState()
    t = 1_000_000_000_000
    # age = 100ms (well under 300ms)
    frame = mk_frame(ts_event_ns=t - 100_000_000)
    action = evaluate(frame, t, state, cfg, FixedScorer(10.0))
    assert action.kind == "ENTRY"


def test_exactly_at_age_limit_passes():
    cfg = mk_config(entry_threshold=5.0, max_signal_age_ms=300)
    state = RouterState()
    t = 1_000_000_000_000
    frame = mk_frame(ts_event_ns=t - 300_000_000)  # age = 300ms exactly
    action = evaluate(frame, t, state, cfg, FixedScorer(10.0))
    assert action.kind == "ENTRY"


def test_one_ns_over_limit_gates():
    cfg = mk_config(entry_threshold=5.0, max_signal_age_ms=300)
    state = RouterState()
    t = 1_000_000_000_000
    frame = mk_frame(ts_event_ns=t - 300_000_001)  # age = 300ms + 1ns
    action = evaluate(frame, t, state, cfg, FixedScorer(10.0))
    assert action.kind == "GATED"
    assert action.gated_reason == "MAX_AGE"


def test_very_stale_gates():
    cfg = mk_config(entry_threshold=5.0, max_signal_age_ms=300)
    state = RouterState()
    t = 1_000_000_000_000
    frame = mk_frame(ts_event_ns=t - 2_000_000_000)  # 2s old
    action = evaluate(frame, t, state, cfg, FixedScorer(10.0))
    assert action.kind == "GATED"
    assert action.gated_reason == "MAX_AGE"
