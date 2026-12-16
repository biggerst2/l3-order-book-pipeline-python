"""scorer_adapter — wrap smooth5 LightGBM model as Router-compatible ScorerInterface.

Loads `models/mbo_smooth5_retrained_clipped_20260514/{lgbm.txt,thresholds.json}`
and exposes:

    LgbmScorerAdapter.score(features: FeatureFrame) -> float
    build_router_config_from_thresholds(thresholds: dict) -> RouterConfig

Feature mapping (FeatureFrame -> 51-vector):
    - bid, ask, mid, quoted_spread, best_bid_size, best_ask_size: direct from FeatureFrame
    - best_bid_size_delta, best_ask_size_delta, spread_jump: derived from prior frame
    - smooth5_best_bid_size, smooth5_best_ask_size, smooth5_book_imbalance:
        EWMA-5 over the last 5 frames
    - ofi_1s: direct (frame.ofi_1s, integer signed)
    - ofi_30s, ofi_60s, ofi_300s: rolling sum over last N frames of ofi_1s
    - log_ofi_*: signed log1p of |ofi|
    - dofi_bid, dofi_ask: derivative of ofi-bid / ofi-ask over the last 1s
    - depth_replenish_rate: (arrive_bid+arrive_ask) / max(cancel_bid+cancel_ask, 1)
    - iceberg_count_60s: rolling sum of frames where (fill_bid+fill_ask) > 0
        AND arrive was 0 — proxy for iceberg
    - open/high/low/close/volume/trade_delta/trade_count/buy_volume/sell_volume:
        direct
    - trade_sign_acf_*: streaming acf is non-trivial; filled with 0.0 (fail-closed)
    - aggression_ratio, trade_size_entropy, aggr_count_ratio, aggr_volume_ratio,
        aggr_divergence, trade_count_volume_ratio: derived from trade aggregates
    - delta_5s/30s/60s/300s, delta_persist_30_5: rolling sums of trade_delta
    - effective_spread, spread_response: derived from spread and trade activity

Missing features (where streaming derivation is non-trivial) -> 0.0 per
existing live router fillna(0.0) convention (smooth5_live_signal_router.py).

The adapter is single-symbol (one instance per symbol). Multi-symbol daemon
instantiates N adapters.
"""
from __future__ import annotations

import json
import math
from collections import deque
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from v5.exec.router_core import RouterConfig
from v5.features.frame import FeatureFrame


# --------------------------------------------------------------------------
# Threshold helpers
# --------------------------------------------------------------------------
def build_router_config_from_thresholds(
    thresholds: dict,
    *,
    max_signal_age_ms: int = 300,
    long_threshold_key: str = "d80",
    short_threshold_key: str = "d20",
    bar_seconds: float = 1.0,
) -> RouterConfig:
    """Translate a thresholds.json dict -> RouterConfig.

    long  threshold = thresholds[long_threshold_key]   (positive,    e.g. d80 = 8.14)
    short threshold = thresholds[short_threshold_key]  (negative,    e.g. d20 = -5.78)
    min_hold_ms        = hold_bars * bar_seconds * 1000
    reentry_cooldown_ms= cooldown_bars * bar_seconds * 1000
    warmup_bars        = thresholds['warmup_bars']

    `entry_threshold` (symmetric fallback) is set to min(|long|, |short|) so
    that any code path that ignores the asymmetric fields still gates
    correctly on the more permissive side.

    exit_threshold defaults to min(|long|, |short|) / 2 — half-magnitude is
    the existing smooth5 convention. Can be overridden by passing
    thresholds['exit_threshold'].
    """
    long_thr = float(thresholds[long_threshold_key])
    short_thr = float(thresholds[short_threshold_key])
    if long_thr <= 0 or short_thr >= 0:
        raise ValueError(
            f"Asymmetric thresholds: expected long>0 short<0, "
            f"got long={long_thr} short={short_thr}"
        )
    symmetric_floor = min(abs(long_thr), abs(short_thr))
    exit_threshold = float(thresholds.get("exit_threshold", symmetric_floor / 2.0))
    hold_bars = int(thresholds.get("hold_bars", 300))
    cooldown_bars = int(thresholds.get("cooldown_bars", 300))
    warmup_bars = int(thresholds.get("warmup_bars", 300))
    return RouterConfig(
        entry_threshold=symmetric_floor,
        exit_threshold=exit_threshold,
        min_hold_ms=int(hold_bars * bar_seconds * 1000),
        reentry_cooldown_ms=int(cooldown_bars * bar_seconds * 1000),
        max_signal_age_ms=max_signal_age_ms,
        warmup_bars=warmup_bars,
        entry_threshold_long=long_thr,
        entry_threshold_short=short_thr,
    )


# --------------------------------------------------------------------------
# Rolling state
# --------------------------------------------------------------------------
@dataclass
class _RollingFrameState:
    """Per-symbol rolling buffer of recent FeatureFrames + derived rollups."""
    # Bounded ring buffers — capacity matches longest window we need (300s)
    frames: deque  # of FeatureFrame, maxlen=600 (safety margin)
    ofi_30: int = 0
    ofi_60: int = 0
    ofi_300: int = 0
    delta_5: int = 0
    delta_30: int = 0
    delta_60: int = 0
    delta_300: int = 0
    smooth5_bid: float = 0.0  # EWMA-5
    smooth5_ask: float = 0.0
    smooth5_imb: float = 0.0
    last_bid_size: int = 0
    last_ask_size: int = 0
    last_spread: int = 0
    last_ofi_bid_total: int = 0  # cumulative arrive_bid - cancel_bid (for dofi)
    last_ofi_ask_total: int = 0
    iceberg_count_60: int = 0
    _iceberg_q: Optional[deque] = None


_FEATURE_VEC_LEN = 51


class LgbmScorerAdapter:
    """Loads smooth5 LightGBM model and adapts FeatureFrame -> scalar score.

    Maintains a rolling state per instance (single symbol). For multi-symbol
    daemon, instantiate one adapter per symbol.
    """

    __slots__ = ("model_dir", "booster", "thresholds", "feature_names",
                 "_n_features", "_state", "_score_fn", "_ewma_alpha")

    def __init__(self, model_dir: Path, *, ewma_alpha: float = 2.0 / (5 + 1)):
        self.model_dir = Path(model_dir)
        thr_path = self.model_dir / "thresholds.json"
        lgbm_path = self.model_dir / "lgbm.txt"
        if not thr_path.exists():
            raise FileNotFoundError(f"thresholds.json not found: {thr_path}")
        if not lgbm_path.exists():
            raise FileNotFoundError(f"lgbm.txt not found: {lgbm_path}")

        self.thresholds = json.loads(thr_path.read_text())
        self.feature_names = list(self.thresholds["dir_feature_names"])
        self._n_features = len(self.feature_names)

        # Load LightGBM lazily — keeps tests fast and lets the adapter work
        # without lightgbm installed if the consumer never calls score().
        try:
            import lightgbm as lgb
            self.booster = lgb.Booster(model_file=str(lgbm_path))

            def _score_fn(vec):
                import numpy as np
                arr = np.asarray(vec, dtype="float32").reshape(1, -1)
                return float(self.booster.predict(arr)[0])
            self._score_fn = _score_fn
        except ImportError:
            self.booster = None
            self._score_fn = None

        self._ewma_alpha = float(ewma_alpha)
        self._state = _RollingFrameState(frames=deque(maxlen=600))
        self._state._iceberg_q = deque(maxlen=60)

    # ----------------------------------------------------------------------
    def build_router_config(self, **kwargs) -> RouterConfig:
        """Convenience: build a RouterConfig from this model's thresholds."""
        return build_router_config_from_thresholds(self.thresholds, **kwargs)

    # ----------------------------------------------------------------------
    def score(self, features: FeatureFrame) -> float:
        """Compute LightGBM score on a 51-feature vector built from `features`
        + rolling state. Mutates rolling state.
        """
        if self._score_fn is None:
            raise RuntimeError(
                "LightGBM not installed; cannot score. "
                "Install lightgbm or use a stub scorer for tests."
            )
        vec = self._build_feature_vector(features)
        return self._score_fn(vec)

    # ----------------------------------------------------------------------
    def feature_dict(self, features: FeatureFrame) -> dict:
        """Build the named-feature dict (51 entries) for inspection/test.

        DOES advance rolling state (call exactly once per frame).
        """
        vec = self._build_feature_vector(features)
        return dict(zip(self.feature_names, vec))

    # ----------------------------------------------------------------------
    def reset(self) -> None:
        """Clear rolling state (cold-start re-init)."""
        self._state = _RollingFrameState(frames=deque(maxlen=600))
        self._state._iceberg_q = deque(maxlen=60)

    # ----------------------------------------------------------------------
    def _build_feature_vector(self, f: FeatureFrame) -> list:
        """Build the 51-feature vector. Mutates _state."""
        s = self._state

        # ---- Update rolling sums ----
        ofi_1 = int(f.ofi_1s)
        td = int(f.trade_delta)
        s.ofi_30 += ofi_1
        s.ofi_60 += ofi_1
        s.ofi_300 += ofi_1
        s.delta_5 += td
        s.delta_30 += td
        s.delta_60 += td
        s.delta_300 += td

        # Roll off old contributions when window exceeded
        if len(s.frames) >= 30:
            s.ofi_30 -= int(s.frames[-30].ofi_1s)
            s.delta_30 -= int(s.frames[-30].trade_delta)
        if len(s.frames) >= 60:
            s.ofi_60 -= int(s.frames[-60].ofi_1s)
            s.delta_60 -= int(s.frames[-60].trade_delta)
        if len(s.frames) >= 300:
            s.ofi_300 -= int(s.frames[-300].ofi_1s)
            s.delta_300 -= int(s.frames[-300].trade_delta)
        if len(s.frames) >= 5:
            s.delta_5 -= int(s.frames[-5].trade_delta)

        bid_size = int(f.bid_size)
        ask_size = int(f.ask_size)

        # EWMA-5 smoothing
        alpha = self._ewma_alpha
        if not s.frames:
            s.smooth5_bid = float(bid_size)
            s.smooth5_ask = float(ask_size)
        else:
            s.smooth5_bid = alpha * bid_size + (1 - alpha) * s.smooth5_bid
            s.smooth5_ask = alpha * ask_size + (1 - alpha) * s.smooth5_ask
        denom = s.smooth5_bid + s.smooth5_ask
        s.smooth5_imb = (
            (s.smooth5_bid - s.smooth5_ask) / denom if denom > 0 else 0.0
        )

        # Size deltas / spread jump (vs prior frame)
        bid_size_delta = bid_size - s.last_bid_size if s.frames else 0
        ask_size_delta = ask_size - s.last_ask_size if s.frames else 0
        spread_now = int(f.quoted_spread_ticks) if f.quoted_spread_ticks is not None else 0
        spread_jump = spread_now - s.last_spread if s.frames else 0

        # DOFI: change in cumulative one-side OFI over last 1s
        ofi_bid_total_now = s.last_ofi_bid_total + int(f.arrive_bid) - int(f.cancel_bid)
        ofi_ask_total_now = s.last_ofi_ask_total + int(f.arrive_ask) - int(f.cancel_ask)
        dofi_bid = ofi_bid_total_now - s.last_ofi_bid_total
        dofi_ask = ofi_ask_total_now - s.last_ofi_ask_total

        # Iceberg proxy: 1 if (fills > 0) AND (arrives == 0) for this bar
        is_iceberg = int(
            (int(f.fill_bid) + int(f.fill_ask)) > 0
            and (int(f.arrive_bid) + int(f.arrive_ask)) == 0
        )
        # Rolling 60s iceberg count
        if len(s._iceberg_q) == s._iceberg_q.maxlen:
            s.iceberg_count_60 -= s._iceberg_q[0]
        s._iceberg_q.append(is_iceberg)
        s.iceberg_count_60 += is_iceberg

        # Depth replenish rate
        arr_total = int(f.arrive_bid) + int(f.arrive_ask)
        cnc_total = int(f.cancel_bid) + int(f.cancel_ask)
        depth_replenish_rate = arr_total / max(cnc_total, 1)

        # Trade-side aggregates
        buy_v = int(f.buy_volume)
        sell_v = int(f.sell_volume)
        total_v = buy_v + sell_v
        tc = int(f.trade_count)
        aggression_ratio = (buy_v - sell_v) / total_v if total_v > 0 else 0.0
        aggr_count_ratio = 0.0  # cannot derive without per-trade count split
        aggr_volume_ratio = aggression_ratio
        aggr_divergence = 0.0  # cannot derive without per-trade splits
        trade_size_entropy = 0.0  # streaming entropy non-trivial; 0.0 fail-closed
        trade_count_volume_ratio = tc / total_v if total_v > 0 else 0.0
        delta_persist_30_5 = (s.delta_30 - s.delta_5) / max(abs(s.delta_30) + 1, 1)
        effective_spread = float(spread_now)  # without mid-at-trade, proxy
        spread_response = float(spread_jump)

        # Build vector in feature_names order
        named = {
            "bid": float(f.bid_ticks) if f.bid_ticks is not None else 0.0,
            "ask": float(f.ask_ticks) if f.ask_ticks is not None else 0.0,
            "mid": float(f.mid_ticks) if f.mid_ticks is not None else 0.0,
            "quoted_spread": float(spread_now),
            "best_bid_size": float(bid_size),
            "best_ask_size": float(ask_size),
            "best_bid_size_delta": float(bid_size_delta),
            "best_ask_size_delta": float(ask_size_delta),
            "spread_jump": float(spread_jump),
            "smooth5_best_bid_size": float(s.smooth5_bid),
            "smooth5_best_ask_size": float(s.smooth5_ask),
            "smooth5_book_imbalance": float(s.smooth5_imb),
            "ofi_1s": float(ofi_1),
            "ofi_30s": float(s.ofi_30),
            "ofi_60s": float(s.ofi_60),
            "ofi_300s": float(s.ofi_300),
            "dofi_bid": float(dofi_bid),
            "dofi_ask": float(dofi_ask),
            "depth_replenish_rate": float(depth_replenish_rate),
            "iceberg_count_60s": float(s.iceberg_count_60),
            "log_ofi_1s": _signed_log1p(ofi_1),
            "log_ofi_30s": _signed_log1p(s.ofi_30),
            "log_ofi_60s": _signed_log1p(s.ofi_60),
            "log_ofi_300s": _signed_log1p(s.ofi_300),
            "open": float(f.open_ticks) if f.open_ticks is not None else 0.0,
            "high": float(f.high_ticks) if f.high_ticks is not None else 0.0,
            "low": float(f.low_ticks) if f.low_ticks is not None else 0.0,
            "close": float(f.close_ticks) if f.close_ticks is not None else 0.0,
            "volume": float(f.trade_volume),
            "trade_delta": float(td),
            "trade_count": float(tc),
            "buy_volume": float(buy_v),
            "sell_volume": float(sell_v),
            "trade_sign_acf_1": 0.0,
            "trade_sign_acf_2": 0.0,
            "trade_sign_acf_3": 0.0,
            "trade_sign_acf_5": 0.0,
            "trade_sign_acf_10": 0.0,
            "aggression_ratio": aggression_ratio,
            "trade_size_entropy": trade_size_entropy,
            "aggr_count_ratio": aggr_count_ratio,
            "aggr_volume_ratio": aggr_volume_ratio,
            "aggr_divergence": aggr_divergence,
            "trade_count_volume_ratio": trade_count_volume_ratio,
            "delta_5s": float(s.delta_5),
            "delta_30s": float(s.delta_30),
            "delta_60s": float(s.delta_60),
            "delta_300s": float(s.delta_300),
            "delta_persist_30_5": float(delta_persist_30_5),
            "effective_spread": effective_spread,
            "spread_response": spread_response,
        }

        vec = [named.get(name, 0.0) for name in self.feature_names]

        # Commit state updates
        s.last_bid_size = bid_size
        s.last_ask_size = ask_size
        s.last_spread = spread_now
        s.last_ofi_bid_total = ofi_bid_total_now
        s.last_ofi_ask_total = ofi_ask_total_now
        s.frames.append(f)

        return vec


def _signed_log1p(x: float) -> float:
    if x > 0:
        return math.log1p(x)
    if x < 0:
        return -math.log1p(-x)
    return 0.0
