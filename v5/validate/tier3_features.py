"""Tier 3 validator — feature parity vs reference parquet.

Spec v2.1 §15 Tier 3 (PRIMARY SUBSTRATE GATE):
    "Per-feature Pearson > 0.95 across overlapping columns. OFI sign-
    agreement rate > 0.98. OFI-specific Pearson > 0.97 (§16.1)."

Reference: pre-computed DBN feature parquets in
    `live_shadow/features/{date}/databento_l1_features_1s_regen.parquet`
    `live_shadow/features/{date}/databento_dbo_features_1s_regen.parquet`

The L1 parquet holds: open/high/low/close, bid/ask/mid/spread, volumes,
counts, etc.

The DBO parquet holds the OFI 6-term + ofi_1s + cancel/arrive splits.

Comparison strategy:
  - V5 FeatureFrame stream → DataFrame keyed on bucket_ts (second floor)
  - Reference parquet keyed on bucket_ts
  - Inner-join on bucket_ts
  - Per overlapping column → Pearson correlation
  - For OFI: extra sign-agreement rate (% of seconds where signs match)

NOTE on naming mapping (V5 → reference):
    bid_ticks * tick_size  ↔ bid (float)
    ask_ticks * tick_size  ↔ ask
    mid_ticks  * tick_size ↔ mid
    quoted_spread_ticks * tick_size ↔ spread
    bid_size, ask_size, trade_count, trade_volume, buy_volume, sell_volume
        directly map.
    open_ticks/high/low/close * tick_size ↔ open/high/low/close
    ofi_1s ↔ ofi_1s (in DBO parquet)
    arrive_bid, arrive_ask, cancel_bid, cancel_ask ↔ same names in DBO parquet
    (fill_bid, fill_ask have no native DBN equivalent — skipped if absent)
"""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

from v5.validate.replay_harness import ReplayResult


# Spec §15 gates
PER_FEATURE_PEARSON_GATE = 0.95
OFI_PEARSON_GATE = 0.97
OFI_SIGN_AGREEMENT_GATE = 0.98


@dataclass(frozen=True)
class Tier3Report:
    date: str
    per_feature_pearson: dict[str, float]
    ofi_pearson: float
    ofi_sign_agreement: float
    features_passing: list[str]
    features_failing: list[str]
    n_seconds_compared: int
    gate_pass: bool
    failures: list[str]


def _pearson_series(xs, ys) -> float:
    """Pearson correlation of two equal-length iterables.

    Skips entries where either side is NaN. Returns nan if <2 valid pairs
    or zero variance on either side.
    """
    n = 0
    sx = 0.0
    sy = 0.0
    sxx = 0.0
    syy = 0.0
    sxy = 0.0
    for x, y in zip(xs, ys):
        if x is None or y is None:
            continue
        try:
            fx = float(x)
            fy = float(y)
        except (TypeError, ValueError):
            continue
        if fx != fx or fy != fy:  # nan
            continue
        n += 1
        sx += fx
        sy += fy
        sxx += fx * fx
        syy += fy * fy
        sxy += fx * fy
    if n < 2:
        return float("nan")
    mx = sx / n
    my = sy / n
    cov = sxy / n - mx * my
    vx = sxx / n - mx * mx
    vy = syy / n - my * my
    if vx <= 0 or vy <= 0:
        return float("nan")
    return cov / (vx ** 0.5 * vy ** 0.5)


def _sign_agreement(xs, ys) -> float:
    """Fraction of (x, y) pairs where sign(x) == sign(y).

    Skips NaN. Returns 1.0 if both zero. Returns nan on empty.
    """
    n_total = 0
    n_agree = 0
    for x, y in zip(xs, ys):
        if x is None or y is None:
            continue
        try:
            fx = float(x); fy = float(y)
        except (TypeError, ValueError):
            continue
        if fx != fx or fy != fy:
            continue
        n_total += 1
        sx = 0 if fx == 0 else (1 if fx > 0 else -1)
        sy = 0 if fy == 0 else (1 if fy > 0 else -1)
        if sx == sy:
            n_agree += 1
    if n_total == 0:
        return float("nan")
    return n_agree / n_total


def _v5_frames_to_df(
    result: ReplayResult,
    *,
    tick_size: float = 0.25,
):
    """Convert FeatureFrame list → pandas DataFrame keyed on bucket_ts UTC.

    Returns DataFrame with columns matching the reference parquet schema.
    """
    import pandas as pd

    rows = []
    for f in result.feature_frames:
        bid = f.bid_ticks * tick_size if f.bid_ticks is not None else float("nan")
        ask = f.ask_ticks * tick_size if f.ask_ticks is not None else float("nan")
        mid = f.mid_ticks * tick_size if f.mid_ticks is not None else float("nan")
        spread = (f.quoted_spread_ticks * tick_size
                  if f.quoted_spread_ticks is not None else float("nan"))
        op = f.open_ticks * tick_size if f.open_ticks is not None else float("nan")
        hi = f.high_ticks * tick_size if f.high_ticks is not None else float("nan")
        lo = f.low_ticks * tick_size if f.low_ticks is not None else float("nan")
        cl = f.close_ticks * tick_size if f.close_ticks is not None else float("nan")
        rows.append({
            "bucket_ts_ns": f.ts_event_ns,
            "bid": bid,
            "ask": ask,
            "mid": mid,
            "spread": spread,
            "bid_size": f.bid_size,
            "ask_size": f.ask_size,
            "trade_count": f.trade_count,
            "trade_volume": f.trade_volume,
            "buy_volume": f.buy_volume,
            "sell_volume": f.sell_volume,
            "delta": f.trade_delta,
            "open": op,
            "high": hi,
            "low": lo,
            "close": cl,
            "arrive_bid": f.arrive_bid,
            "arrive_ask": f.arrive_ask,
            "cancel_bid": f.cancel_bid,
            "cancel_ask": f.cancel_ask,
            "ofi_1s": f.ofi_1s,
        })
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows)
    df["bucket_ts"] = pd.to_datetime(df["bucket_ts_ns"], unit="ns", utc=True)
    df = df.set_index("bucket_ts").drop(columns=["bucket_ts_ns"])
    return df


def run_tier3(
    v5_result: ReplayResult,
    dbn_features_path: Path,
    *,
    date: str = "",
    tick_size: float = 0.25,
    dbo_features_path: Optional[Path] = None,
) -> Tier3Report:
    """Tier 3 gate: per-feature Pearson + OFI-specific gates.

    Args:
        v5_result: from ReplayHarness.finalize()
        dbn_features_path: path to databento_l1_features_1s parquet
                          (L1 features: bid/ask/mid/spread/OHLC/volumes)
        dbo_features_path: optional path to databento_dbo_features_1s
                          parquet (OFI 6-term + cancel/arrive splits).
                          If None, OFI gates are computed as nan.
        date: yyyymmdd label

    Returns: Tier3Report.
    """
    import pandas as pd

    v5_df = _v5_frames_to_df(v5_result, tick_size=tick_size)
    ref_df = pd.read_parquet(dbn_features_path)
    if "bucket_ts" in ref_df.columns:
        ref_df = ref_df.set_index("bucket_ts")

    # Optional: merge OFI features
    if dbo_features_path is not None and Path(dbo_features_path).exists():
        dbo_df = pd.read_parquet(dbo_features_path)
        if "bucket_ts" in dbo_df.columns:
            dbo_df = dbo_df.set_index("bucket_ts")
        # only OFI-related columns to avoid name collisions
        ofi_cols = [c for c in (
            "ofi_1s", "arrive_bid", "arrive_ask", "cancel_bid", "cancel_ask",
        ) if c in dbo_df.columns]
        if ofi_cols:
            # right-join on index (bucket_ts)
            ref_df = ref_df.join(dbo_df[ofi_cols], how="left", rsuffix="_dbo")

    if v5_df.empty or ref_df.empty:
        return Tier3Report(
            date=date, per_feature_pearson={}, ofi_pearson=float("nan"),
            ofi_sign_agreement=float("nan"),
            features_passing=[], features_failing=[],
            n_seconds_compared=0, gate_pass=False,
            failures=["v5_df or ref_df is empty"],
        )

    # Inner-join on index (bucket_ts)
    overlap = v5_df.join(ref_df, how="inner", lsuffix="_v5", rsuffix="_ref")
    n_compared = len(overlap)
    if n_compared < 2:
        return Tier3Report(
            date=date, per_feature_pearson={}, ofi_pearson=float("nan"),
            ofi_sign_agreement=float("nan"),
            features_passing=[], features_failing=[],
            n_seconds_compared=n_compared, gate_pass=False,
            failures=[f"only {n_compared} overlapping second(s)"],
        )

    # Discover overlapping columns (post-merge: '_v5' / '_ref' suffixes
    # where both sides had the same name)
    per_feature: dict[str, float] = {}
    common_cols: list[str] = []
    for c in v5_df.columns:
        v5_col = f"{c}_v5" if f"{c}_v5" in overlap.columns else c
        ref_col = f"{c}_ref" if f"{c}_ref" in overlap.columns else c
        if v5_col not in overlap.columns or ref_col not in overlap.columns:
            continue
        if v5_col == ref_col:
            # shouldn't happen post-join, but skip if so
            continue
        common_cols.append(c)
        per_feature[c] = _pearson_series(overlap[v5_col], overlap[ref_col])

    # OFI specific
    ofi_pearson = per_feature.get("ofi_1s", float("nan"))
    if "ofi_1s_v5" in overlap.columns and "ofi_1s_ref" in overlap.columns:
        ofi_sign_agreement = _sign_agreement(
            overlap["ofi_1s_v5"], overlap["ofi_1s_ref"])
    else:
        ofi_sign_agreement = float("nan")

    passing: list[str] = []
    failing: list[str] = []
    failures: list[str] = []
    for col, p in per_feature.items():
        if p != p:  # nan
            failing.append(col)
            failures.append(f"{col}: pearson is NaN")
        elif p >= PER_FEATURE_PEARSON_GATE:
            passing.append(col)
        else:
            failing.append(col)
            failures.append(
                f"{col}: pearson {p:.4f} < gate {PER_FEATURE_PEARSON_GATE}"
            )

    # OFI extra gates
    if not (ofi_pearson != ofi_pearson) and ofi_pearson < OFI_PEARSON_GATE:
        failures.append(
            f"ofi_1s: pearson {ofi_pearson:.4f} < OFI gate {OFI_PEARSON_GATE}"
        )
    if (not (ofi_sign_agreement != ofi_sign_agreement)
            and ofi_sign_agreement < OFI_SIGN_AGREEMENT_GATE):
        failures.append(
            f"ofi_1s: sign-agreement {ofi_sign_agreement:.4f} < gate "
            f"{OFI_SIGN_AGREEMENT_GATE}"
        )

    return Tier3Report(
        date=date,
        per_feature_pearson=per_feature,
        ofi_pearson=ofi_pearson,
        ofi_sign_agreement=ofi_sign_agreement,
        features_passing=passing,
        features_failing=failing,
        n_seconds_compared=n_compared,
        gate_pass=len(failures) == 0,
        failures=failures,
    )
