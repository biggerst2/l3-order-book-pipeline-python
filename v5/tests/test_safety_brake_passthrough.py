"""SafetyBrakeManager doesn't fire on normal flow."""
from __future__ import annotations

from v5.daemon.safety_brake import SafetyBrakeConfig, SafetyBrakeManager
from v5.exec.router_core import RouterAction


def test_brake_passes_normal_telemetry():
    brake = SafetyBrakeManager(SafetyBrakeConfig())
    snap = {
        "pnl_realized_total": 50.0,
        "pnl_realized_hour": 50.0,
        "trade_count_hour": 5,
        "bbo_cross_rate": 0.001,
        "nan_feature_rate": 0.0,
    }
    assert brake.check(snap) is None
    assert brake.fire_count == 0


def test_brake_apply_to_router_is_noop_when_no_fire():
    brake = SafetyBrakeManager(SafetyBrakeConfig())
    snap = {"pnl_realized_total": 0.0, "trade_count_hour": 0,
            "bbo_cross_rate": 0.0, "nan_feature_rate": 0.0}
    brake.check(snap)
    action = RouterAction(kind="ENTRY", direction=1, score=10.0, t_ns=1000)
    out = brake.apply_to_router(action, current_position=0)
    # Unchanged
    assert out == action


def test_brake_passes_winning_pnl():
    brake = SafetyBrakeManager(SafetyBrakeConfig(daily_loss_limit_usd=1000.0))
    snap = {"pnl_realized_total": +5000.0, "trade_count_hour": 10,
            "bbo_cross_rate": 0.0, "nan_feature_rate": 0.0}
    assert brake.check(snap) is None
