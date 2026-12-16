"""Verify thresholds.json -> RouterConfig translation."""
from __future__ import annotations

import pytest

from v5.daemon.scorer_adapter import build_router_config_from_thresholds


def test_basic_asymmetric_translation():
    thresholds = {
        "d80": 8.14,
        "d20": -5.78,
        "hold_bars": 300,
        "cooldown_bars": 300,
        "warmup_bars": 300,
        "dir_feature_names": [],
    }
    cfg = build_router_config_from_thresholds(thresholds)
    assert cfg.entry_threshold_long == 8.14
    assert cfg.entry_threshold_short == -5.78
    # symmetric fallback = min magnitude
    assert cfg.entry_threshold == pytest.approx(5.78)
    assert cfg.min_hold_ms == 300_000
    assert cfg.reentry_cooldown_ms == 300_000
    assert cfg.warmup_bars == 300


def test_translation_rejects_bad_signs():
    thresholds = {
        "d80": -1.0,  # bad
        "d20": -5.0,
        "hold_bars": 1,
        "cooldown_bars": 1,
        "warmup_bars": 0,
    }
    with pytest.raises(ValueError):
        build_router_config_from_thresholds(thresholds)


def test_translation_custom_keys():
    thresholds = {
        "d89": 10.0,
        "d01": -8.0,
        "hold_bars": 60,
        "cooldown_bars": 30,
        "warmup_bars": 100,
    }
    cfg = build_router_config_from_thresholds(
        thresholds, long_threshold_key="d89", short_threshold_key="d01",
    )
    assert cfg.entry_threshold_long == 10.0
    assert cfg.entry_threshold_short == -8.0
    assert cfg.entry_threshold == 8.0
    assert cfg.min_hold_ms == 60_000


def test_router_uses_asymmetric_gate_for_entry():
    """Score at +6.5 should pass for symmetric=5.78 but FAIL for long=8.14."""
    from v5.exec.router_core import RouterConfig, evaluate, RouterState
    from v5.tests._exec_helpers import FixedScorer, mk_frame

    cfg = RouterConfig(
        entry_threshold=5.78,
        entry_threshold_long=8.14,
        entry_threshold_short=-5.78,
        exit_threshold=3.0,
        warmup_bars=0,
    )
    scorer = FixedScorer(6.5)
    state = RouterState()
    action = evaluate(mk_frame(ts_event_ns=1000), 1000, state, cfg, scorer)
    assert action.kind == "GATED"
    assert action.gated_reason == "BELOW_THRESHOLD"


def test_router_asymmetric_gate_allows_long_at_long_threshold():
    from v5.exec.router_core import RouterConfig, evaluate, RouterState
    from v5.tests._exec_helpers import FixedScorer, mk_frame

    cfg = RouterConfig(
        entry_threshold=5.78,
        entry_threshold_long=8.14,
        entry_threshold_short=-5.78,
        exit_threshold=3.0,
        warmup_bars=0,
    )
    scorer = FixedScorer(8.5)  # >= long_thr
    state = RouterState()
    action = evaluate(mk_frame(ts_event_ns=1000), 1000, state, cfg, scorer)
    assert action.kind == "ENTRY"
    assert action.direction == 1


def test_router_asymmetric_gate_allows_short_at_short_threshold():
    from v5.exec.router_core import RouterConfig, evaluate, RouterState
    from v5.tests._exec_helpers import FixedScorer, mk_frame

    cfg = RouterConfig(
        entry_threshold=5.78,
        entry_threshold_long=8.14,
        entry_threshold_short=-5.78,
        exit_threshold=3.0,
        warmup_bars=0,
    )
    scorer = FixedScorer(-6.0)  # <= short_thr (-5.78)
    state = RouterState()
    action = evaluate(mk_frame(ts_event_ns=1000), 1000, state, cfg, scorer)
    assert action.kind == "ENTRY"
    assert action.direction == -1
