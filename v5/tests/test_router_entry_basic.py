"""Router ENTRY when score >= threshold + position=0 + age OK."""
from __future__ import annotations

from v5.exec.router_core import RouterState, evaluate
from v5.tests._exec_helpers import FixedScorer, mk_config, mk_frame


def test_entry_long_when_score_above_threshold():
    cfg = mk_config(entry_threshold=5.0)
    state = RouterState()
    t = 1_000_000_000_000
    frame = mk_frame(ts_event_ns=t)
    scorer = FixedScorer(value=10.0)
    action = evaluate(frame, t, state, cfg, scorer)
    assert action.kind == "ENTRY"
    assert action.direction == +1
    assert action.score == 10.0


def test_entry_short_when_score_below_negative_threshold():
    cfg = mk_config(entry_threshold=5.0)
    state = RouterState()
    t = 1_000_000_000_000
    frame = mk_frame(ts_event_ns=t)
    action = evaluate(frame, t, state, cfg, FixedScorer(-7.5))
    assert action.kind == "ENTRY"
    assert action.direction == -1


def test_gated_below_threshold():
    cfg = mk_config(entry_threshold=5.0)
    state = RouterState()
    t = 1_000_000_000_000
    frame = mk_frame(ts_event_ns=t)
    action = evaluate(frame, t, state, cfg, FixedScorer(2.0))
    assert action.kind == "GATED"
    assert action.gated_reason == "BELOW_THRESHOLD"


def test_gated_blackout_blocks_entry():
    cfg = mk_config(entry_threshold=5.0)
    state = RouterState()
    t = 1_000_000_000_000
    frame = mk_frame(ts_event_ns=t, in_blackout=True)
    action = evaluate(frame, t, state, cfg, FixedScorer(10.0))
    assert action.kind == "GATED"
    assert action.gated_reason == "BOOK_BLACKOUT"


def test_gated_no_feature():
    cfg = mk_config(entry_threshold=5.0)
    state = RouterState()
    action = evaluate(None, 1, state, cfg, FixedScorer(10.0))
    assert action.kind == "GATED"
    assert action.gated_reason == "NO_FEATURE"
