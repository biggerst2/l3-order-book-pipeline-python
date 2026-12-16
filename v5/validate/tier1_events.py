"""Tier 1 validator — event counts + per-second message rate vs Databento.

Spec v2.1 §15 Tier 1:
    "Cumulative event counts per (action, side) within ±5-10 % of
    Databento reference for the same RTH window. Per-second message
    counts: Pearson > 0.98 between V5 and Databento."

Per-action gate (spec §15):
    A, C, T  → within 5%   (0.95..1.05)
    M, F     → within 10%  (0.90..1.10)
    R        → not counted (clear/snapshot — rare)

Per-second message-count gate:
    Pearson > 0.98 across all 1-s buckets in the RTH window minus the
    first 5 minutes (boot transients).

The Databento reference is loaded as an MBO .dbn.zst file. We filter to
the highest-volume instrument_id in the file (front-month NQM6).

Pure function: input ReplayResult + dbn path → Tier1Report. No I/O
beyond reading the dbn file.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

from v5.validate.replay_harness import ReplayResult


# RTH window (UTC): NQ futures RTH = 13:30 - 20:00 UTC
RTH_START_UTC_SECONDS = 13 * 3600 + 30 * 60  # 48600
RTH_END_UTC_SECONDS = 20 * 3600              # 72000

# Boot transient skip (first 5 minutes)
BOOT_SKIP_SECONDS = 5 * 60

# Per-action tolerance bands
ACTION_TOLERANCE = {
    "A": (0.95, 1.05),
    "C": (0.95, 1.05),
    "T": (0.95, 1.05),
    "M": (0.90, 1.10),
    "F": (0.90, 1.10),
}

# Per-second Pearson gate
PEARSON_GATE = 0.98


@dataclass(frozen=True)
class Tier1Report:
    date: str
    v5_action_counts: dict[str, int]
    dbn_action_counts: dict[str, int]
    ratios: dict[str, float]                # v5_count / dbn_count per action
    per_second_pearson: float
    n_seconds_compared: int
    gate_pass: bool
    failures: list[str]


def _seconds_of_day_utc(ts_ns: int) -> int:
    """Return seconds-of-day in UTC from int64 ns epoch."""
    return (ts_ns // 1_000_000_000) % 86400


def _in_rth(ts_ns: int) -> bool:
    s = _seconds_of_day_utc(ts_ns)
    return RTH_START_UTC_SECONDS <= s < RTH_END_UTC_SECONDS


def _pearson(xs: list[float], ys: list[float]) -> float:
    """Plain Pearson correlation. Returns nan on degenerate input."""
    n = len(xs)
    if n != len(ys) or n < 2:
        return float("nan")
    mx = sum(xs) / n
    my = sum(ys) / n
    num = 0.0
    sxx = 0.0
    syy = 0.0
    for x, y in zip(xs, ys):
        dx = x - mx
        dy = y - my
        num += dx * dy
        sxx += dx * dx
        syy += dy * dy
    if sxx <= 0 or syy <= 0:
        return float("nan")
    return num / (sxx ** 0.5 * syy ** 0.5)


def _v5_action_counts(result: ReplayResult) -> dict[str, int]:
    """Sum V5 MboMsg counts by action within RTH (minus boot skip)."""
    counts: dict[str, int] = {}
    # Boot skip is relative to FIRST in-RTH message
    first_rth_ts: Optional[int] = None
    for m in result.mbo_msgs:
        if not _in_rth(m.ts_event_ns):
            continue
        if first_rth_ts is None:
            first_rth_ts = m.ts_event_ns
        if m.ts_event_ns < first_rth_ts + BOOT_SKIP_SECONDS * 1_000_000_000:
            continue
        counts[m.action] = counts.get(m.action, 0) + 1
    return counts


def _v5_per_second_counts(result: ReplayResult) -> dict[int, int]:
    """Bucket V5 MboMsg events to per-second counts (UTC ts // 1e9)."""
    buckets: dict[int, int] = {}
    first_rth_ts: Optional[int] = None
    for m in result.mbo_msgs:
        if not _in_rth(m.ts_event_ns):
            continue
        if first_rth_ts is None:
            first_rth_ts = m.ts_event_ns
        if m.ts_event_ns < first_rth_ts + BOOT_SKIP_SECONDS * 1_000_000_000:
            continue
        s = m.ts_event_ns // 1_000_000_000
        buckets[s] = buckets.get(s, 0) + 1
    return buckets


def _load_dbn_action_counts_and_rate(
    dbn_path: Path,
) -> tuple[dict[str, int], dict[int, int]]:
    """Load Databento MBO file → per-action counts + per-second rate.

    Filters to the highest-volume instrument_id in the file (front-month).
    Only counts events within RTH (minus boot skip from first RTH event).
    """
    import databento as db

    store = db.DBNStore.from_file(str(dbn_path))
    df = store.to_df(price_type="float")  # default DataFrame

    # Filter to highest-volume instrument_id (front month)
    if "instrument_id" in df.columns:
        vol_by_iid = df.groupby("instrument_id").size()
        front_iid = int(vol_by_iid.idxmax())
        df = df[df["instrument_id"] == front_iid]

    # ts_event from DBN is pandas Timestamp (UTC). Convert to int64 ns.
    if hasattr(df.index, "view"):
        ts_event_ns_arr = df.index.view("int64")
    else:
        ts_event_ns_arr = df["ts_event"].astype("int64").to_numpy()

    actions = df["action"].astype(str).tolist()

    counts: dict[str, int] = {}
    rate: dict[int, int] = {}
    first_rth_ts: Optional[int] = None
    skip_ns = BOOT_SKIP_SECONDS * 1_000_000_000

    for ts_ns, action in zip(ts_event_ns_arr, actions):
        ts_ns = int(ts_ns)
        if not _in_rth(ts_ns):
            continue
        if first_rth_ts is None:
            first_rth_ts = ts_ns
        if ts_ns < first_rth_ts + skip_ns:
            continue
        counts[action] = counts.get(action, 0) + 1
        s = ts_ns // 1_000_000_000
        rate[s] = rate.get(s, 0) + 1
    return counts, rate


def run_tier1(
    v5_result: ReplayResult,
    dbn_path: Path,
    *,
    date: str = "",
) -> Tier1Report:
    """Tier 1 gate: event-count ratios + per-second Pearson.

    Args:
        v5_result: output of ReplayHarness.finalize()
        dbn_path: path to Databento .dbn.zst MBO file
        date: optional yyyymmdd label for the report

    Returns: Tier1Report with gate_pass + failures.
    """
    v5_counts = _v5_action_counts(v5_result)
    v5_rate = _v5_per_second_counts(v5_result)
    dbn_counts, dbn_rate = _load_dbn_action_counts_and_rate(dbn_path)

    # Per-action ratios
    ratios: dict[str, float] = {}
    failures: list[str] = []
    for action, (lo, hi) in ACTION_TOLERANCE.items():
        v = v5_counts.get(action, 0)
        d = dbn_counts.get(action, 0)
        if d == 0:
            ratio = float("inf") if v > 0 else 1.0
        else:
            ratio = v / d
        ratios[action] = ratio
        if not (lo <= ratio <= hi):
            failures.append(
                f"action {action}: ratio={ratio:.3f} outside [{lo:.2f},{hi:.2f}] "
                f"(v5={v}, dbn={d})"
            )

    # Per-second Pearson: align on common second-buckets
    common_secs = sorted(set(v5_rate.keys()) & set(dbn_rate.keys()))
    xs = [float(v5_rate[s]) for s in common_secs]
    ys = [float(dbn_rate[s]) for s in common_secs]
    pearson = _pearson(xs, ys) if len(common_secs) >= 2 else float("nan")

    if pearson != pearson:  # nan
        failures.append("per-second pearson is NaN (insufficient overlap)")
    elif pearson < PEARSON_GATE:
        failures.append(
            f"per-second pearson {pearson:.4f} below gate {PEARSON_GATE}"
        )

    return Tier1Report(
        date=date,
        v5_action_counts=v5_counts,
        dbn_action_counts=dbn_counts,
        ratios=ratios,
        per_second_pearson=pearson,
        n_seconds_compared=len(common_secs),
        gate_pass=len(failures) == 0,
        failures=failures,
    )
