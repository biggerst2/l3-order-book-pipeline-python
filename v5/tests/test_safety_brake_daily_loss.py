"""SafetyBrakeManager fires at PnL threshold."""
from __future__ import annotations

from v5.daemon.safety_brake import (
    BRAKE_DAILY_LOSS,
    BRAKE_BBO_CROSS,
    BRAKE_NAN_FEATURES,
    SafetyBrakeConfig,
    SafetyBrakeManager,
)
from v5.exec.router_core import RouterAction


def test_brake_fires_at_daily_loss_limit():
    brake = SafetyBrakeManager(SafetyBrakeConfig(daily_loss_limit_usd=2000.0))
    snap = {"pnl_realized_total": -2500.0, "pnl_realized_hour": -100.0,
            "trade_count_hour": 5, "bbo_cross_rate": 0.0, "nan_feature_rate": 0.0}
    reason = brake.check(snap)
    assert reason == BRAKE_DAILY_LOSS
    assert brake.fire_count == 1


def test_brake_does_not_fire_just_below_limit():
    brake = SafetyBrakeManager(SafetyBrakeConfig(daily_loss_limit_usd=2000.0))
    snap = {"pnl_realized_total": -1999.99, "pnl_realized_hour": -100.0,
            "trade_count_hour": 5, "bbo_cross_rate": 0.0, "nan_feature_rate": 0.0}
    assert brake.check(snap) is None
    assert brake.fire_count == 0


def test_brake_fires_on_high_bbo_cross_rate():
    brake = SafetyBrakeManager(SafetyBrakeConfig(max_bbo_cross_rate=0.01))
    snap = {"pnl_realized_total": 0.0, "trade_count_hour": 0,
            "bbo_cross_rate": 0.02, "nan_feature_rate": 0.0}
    assert brake.check(snap) == BRAKE_BBO_CROSS


def test_brake_fires_on_high_nan_feature_rate():
    brake = SafetyBrakeManager(SafetyBrakeConfig(max_nan_feature_rate=0.05))
    snap = {"pnl_realized_total": 0.0, "trade_count_hour": 0,
            "bbo_cross_rate": 0.0, "nan_feature_rate": 0.1}
    assert brake.check(snap) == BRAKE_NAN_FEATURES


def test_brake_apply_to_router_forces_exit_in_position():
    brake = SafetyBrakeManager(SafetyBrakeConfig(daily_loss_limit_usd=100.0))
    snap = {"pnl_realized_total": -500.0, "trade_count_hour": 0,
            "bbo_cross_rate": 0.0, "nan_feature_rate": 0.0}
    assert brake.check(snap) == BRAKE_DAILY_LOSS
    # Now in a +1 position; an ENTRY action should be force-EXIT'd
    action = RouterAction(kind="ENTRY", direction=1, score=10.0, t_ns=1000)
    out = brake.apply_to_router(action, current_position=1)
    assert out.kind == "EXIT"
    assert out.direction == -1
    assert "BRAKE_" in out.gated_reason


def test_brake_apply_to_router_forces_hold_when_flat():
    brake = SafetyBrakeManager(SafetyBrakeConfig(daily_loss_limit_usd=100.0))
    snap = {"pnl_realized_total": -500.0, "trade_count_hour": 0,
            "bbo_cross_rate": 0.0, "nan_feature_rate": 0.0}
    brake.check(snap)
    action = RouterAction(kind="ENTRY", direction=1, score=10.0, t_ns=1000)
    out = brake.apply_to_router(action, current_position=0)
    assert out.kind == "HOLD"


def test_brake_no_telemetry_fails_closed():
    brake = SafetyBrakeManager(SafetyBrakeConfig())
    assert brake.check(None) == "NO_TELEMETRY"


def test_brake_disabled_skips_checks():
    brake = SafetyBrakeManager(SafetyBrakeConfig(enabled=False))
    assert brake.check(None) is None
    snap = {"pnl_realized_total": -1e9}
    assert brake.check(snap) is None
