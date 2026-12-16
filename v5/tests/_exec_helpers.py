"""Shared test helpers for v5/exec/ tests."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

from v5.exec.router_core import RouterConfig
from v5.features.frame import FeatureFrame


def mk_frame(
    *,
    ts_event_ns: int = 1_000_000_000_000,
    symbol: str = "NQM6",
    in_blackout: bool = False,
    bid_ticks: Optional[int] = 100,
    ask_ticks: Optional[int] = 101,
    bid_size: int = 10,
    ask_size: int = 12,
) -> FeatureFrame:
    """Construct a minimally-valid FeatureFrame for router/poll tests."""
    return FeatureFrame(
        ts_event_ns=ts_event_ns,
        symbol=symbol,
        bid_ticks=bid_ticks,
        ask_ticks=ask_ticks,
        bid_size=bid_size,
        ask_size=ask_size,
        mid_ticks=(bid_ticks + ask_ticks) / 2.0
            if bid_ticks is not None and ask_ticks is not None else None,
        quoted_spread_ticks=(ask_ticks - bid_ticks)
            if bid_ticks is not None and ask_ticks is not None else None,
        book_imbalance=((bid_size - ask_size) / (bid_size + ask_size))
            if (bid_size + ask_size) > 0 else None,
        arrive_bid=0, cancel_bid=0, fill_bid=0,
        arrive_ask=0, cancel_ask=0, fill_ask=0, ofi_1s=0,
        trade_count=0, trade_volume=0,
        buy_volume=0, sell_volume=0, trade_delta=0,
        open_ticks=None, high_ticks=None, low_ticks=None, close_ticks=None,
        in_blackout=in_blackout,
        n_events=0,
    )


@dataclass
class FixedScorer:
    """Scorer returning a constant value — for deterministic router tests."""
    value: float = 0.0

    def score(self, features: FeatureFrame) -> float:
        return self.value


@dataclass
class CallableScorer:
    """Scorer that calls an arbitrary fn(features) -> float."""
    fn: object  # Callable[[FeatureFrame], float]

    def score(self, features: FeatureFrame) -> float:
        return float(self.fn(features))


def mk_config(
    *,
    entry_threshold: float = 5.0,
    exit_threshold: float = 3.0,
    min_hold_ms: int = 60_000,
    reentry_cooldown_ms: int = 30_000,
    max_signal_age_ms: int = 300,
    warmup_bars: int = 0,
) -> RouterConfig:
    return RouterConfig(
        entry_threshold=entry_threshold,
        exit_threshold=exit_threshold,
        min_hold_ms=min_hold_ms,
        reentry_cooldown_ms=reentry_cooldown_ms,
        max_signal_age_ms=max_signal_age_ms,
        warmup_bars=warmup_bars,
    )
