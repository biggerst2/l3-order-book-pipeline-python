"""Router warmup_bars gating — first N evaluations suppressed."""
from __future__ import annotations

from v5.exec.router_core import RouterState, evaluate
from v5.tests._exec_helpers import FixedScorer, mk_config, mk_frame


def test_warmup_blocks_entry():
    cfg = mk_config(entry_threshold=5.0, warmup_bars=10)
    state = RouterState(warmup_bars_seen=5)
    t = 1_000_000_000_000
    frame = mk_frame(ts_event_ns=t)
    action = evaluate(frame, t, state, cfg, FixedScorer(10.0))
    assert action.kind == "GATED"
    assert action.gated_reason == "WARMUP"


def test_warmup_complete_allows_entry():
    cfg = mk_config(entry_threshold=5.0, warmup_bars=10)
    state = RouterState(warmup_bars_seen=10)
    t = 1_000_000_000_000
    frame = mk_frame(ts_event_ns=t)
    action = evaluate(frame, t, state, cfg, FixedScorer(10.0))
    assert action.kind == "ENTRY"


def test_warmup_zero_allows_immediately():
    cfg = mk_config(entry_threshold=5.0, warmup_bars=0)
    state = RouterState()
    t = 1_000_000_000_000
    frame = mk_frame(ts_event_ns=t)
    action = evaluate(frame, t, state, cfg, FixedScorer(10.0))
    assert action.kind == "ENTRY"
