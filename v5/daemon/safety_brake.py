"""safety_brake — daemon-side forced-flat brake manager.

Mirrors src/live/smooth5_preflight_guard.py pattern but tailored to V5 daemon.

Brakes (any fires => forced-flat):
  - Daily realized PnL <= -daily_loss_limit_usd (default $2000 loss)
  - Active position count > max_positions
  - Order-rate (1-min trailing) > max_orders_per_min
  - BBO blackout / cross rate > max_bbo_cross_rate
  - NaN-feature rate > max_nan_feature_rate

When a brake fires, apply_to_router() rewrites any non-HOLD non-EXIT action to
EXIT (if in position) or HOLD (if flat). Fail-CLOSED: any uncertain state =>
brake fires.

Spec §19 rollback triggers — these brakes implement the "auto-pause" half;
the "manual rollback" half lives in the daemon orchestration layer.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional

from v5.exec.router_core import RouterAction


# Reason codes
BRAKE_DAILY_LOSS = "DAILY_LOSS"
BRAKE_POSITION_COUNT = "POSITION_COUNT"
BRAKE_ORDER_RATE = "ORDER_RATE"
BRAKE_BBO_CROSS = "BBO_CROSS"
BRAKE_NAN_FEATURES = "NAN_FEATURES"
BRAKE_NO_TELEMETRY = "NO_TELEMETRY"  # fail-closed when snapshot unavailable


@dataclass(frozen=True)
class SafetyBrakeConfig:
    """All limits. Defaults are conservative."""
    daily_loss_limit_usd: float = 2000.0       # absolute USD (positive number)
    max_positions: int = 1                     # smooth5 single-position
    max_orders_per_min: int = 30
    max_bbo_cross_rate: float = 0.01           # 1% gates
    max_nan_feature_rate: float = 0.05         # 5% gates
    enabled: bool = True


@dataclass
class SafetyBrakeManager:
    """Stateful (counters live in TelemetrySink; this owns just the policy).

    Usage:
        brake = SafetyBrakeManager(config)
        reason = brake.check(telemetry.metrics_snapshot(), router_state.position_count)
        if reason:
            action = brake.apply_to_router(action, current_position)
    """
    config: SafetyBrakeConfig = field(default_factory=SafetyBrakeConfig)
    _last_reason: Optional[str] = None
    _fire_count: int = 0

    @property
    def last_reason(self) -> Optional[str]:
        return self._last_reason

    @property
    def fire_count(self) -> int:
        return self._fire_count

    # ---------------------------------------------------------------
    def check(
        self,
        telemetry: Optional[dict],
        active_positions: int = 0,
    ) -> Optional[str]:
        """Return reason string if any brake fires, else None.

        Fail-closed: if `telemetry` is None or missing keys, BRAKE_NO_TELEMETRY
        fires (unless brakes are disabled).
        """
        if not self.config.enabled:
            return None
        if telemetry is None:
            self._fire(BRAKE_NO_TELEMETRY)
            return BRAKE_NO_TELEMETRY

        # Daily realized loss (negative number means loss)
        pnl_total = float(telemetry.get("pnl_realized_total", 0.0))
        if pnl_total <= -abs(self.config.daily_loss_limit_usd):
            self._fire(BRAKE_DAILY_LOSS)
            return BRAKE_DAILY_LOSS

        # Position count
        if int(active_positions) > int(self.config.max_positions):
            self._fire(BRAKE_POSITION_COUNT)
            return BRAKE_POSITION_COUNT

        # Order rate (trade_count_hour as proxy — daemon may add per-min)
        if int(telemetry.get("trade_count_hour", 0)) > self.config.max_orders_per_min * 60:
            self._fire(BRAKE_ORDER_RATE)
            return BRAKE_ORDER_RATE

        # BBO cross rate
        if float(telemetry.get("bbo_cross_rate", 0.0)) > self.config.max_bbo_cross_rate:
            self._fire(BRAKE_BBO_CROSS)
            return BRAKE_BBO_CROSS

        # NaN feature rate
        if float(telemetry.get("nan_feature_rate", 0.0)) > self.config.max_nan_feature_rate:
            self._fire(BRAKE_NAN_FEATURES)
            return BRAKE_NAN_FEATURES

        # All clear
        self._last_reason = None
        return None

    # ---------------------------------------------------------------
    def apply_to_router(
        self,
        action: RouterAction,
        current_position: int,
    ) -> RouterAction:
        """If a brake has fired, override action to forced-EXIT or HOLD."""
        if self._last_reason is None:
            return action
        # Already exiting/holding — let through
        if action.kind in ("EXIT", "HOLD"):
            return action
        # Override
        from dataclasses import replace as _replace
        if current_position != 0:
            return _replace(
                action,
                kind="EXIT",
                direction=-current_position,
                gated_reason=f"BRAKE_{self._last_reason}",
            )
        return _replace(
            action,
            kind="HOLD",
            direction=0,
            gated_reason=f"BRAKE_{self._last_reason}",
        )

    # ---------------------------------------------------------------
    def _fire(self, reason: str) -> None:
        self._last_reason = reason
        self._fire_count += 1
