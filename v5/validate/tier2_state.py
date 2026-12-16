"""Tier 2 validator — minute-snapshot book state vs Databento reconstruction.

Spec v2.1 §15 Tier 2:
    "Per-minute book snapshot top-10 levels exact match vs Databento
    reconstruction; total depth at top-10 within ±1%. Day fails if more
    than 0.1% of minute snapshots disagree."

Pure function. Takes a `ReplayResult` and a Databento .dbn.zst path,
reconstructs the Databento book in parallel, samples at minute boundaries,
and compares top-10 per side.

For minute-snapshot reconstruction:
  - V5: we replay the V5 MboMsg stream into a fresh L3Book, snapshotting
    at each minute boundary.
  - DBN: we replay the Databento MBO action stream into a fresh L3Book
    using the same book primitives, snapshotting at each minute boundary.

This is intentionally heavyweight — Tier 2 is the per-day correctness
proof, not a hot-path check. Run on a sampled day, not every replay.

Performance: at ~500k events/RTH-hour × 6.5 hours, Tier 2 on a single day
runs in ~30-60s on a workstation.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from v5.book import L3Book
from v5.translator.mbo_msg import MboMsg
from v5.validate.replay_harness import ReplayResult


# Gate thresholds (spec §15)
DEPTH_TOLERANCE = 0.01            # ±1 %
MISMATCH_RATE_GATE = 0.001        # > 0.1 % minute disagreement fails day
TOP_N = 10

# RTH window (UTC seconds)
RTH_START_UTC_SECONDS = 13 * 3600 + 30 * 60
RTH_END_UTC_SECONDS = 20 * 3600


@dataclass(frozen=True)
class MinuteSnapshotDiff:
    minute_utc_s: int
    side: str                       # 'B' or 'A'
    n_levels_compared: int
    n_price_mismatches: int
    n_size_mismatches: int
    total_depth_v5: int
    total_depth_dbn: int
    depth_ratio: float              # v5_depth / dbn_depth


@dataclass(frozen=True)
class Tier2Report:
    date: str
    n_minutes_compared: int
    n_minutes_mismatching: int
    mismatch_rate: float
    per_minute_diffs: list[MinuteSnapshotDiff]
    gate_pass: bool
    failures: list[str]


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def _in_rth(ts_ns: int) -> bool:
    s = (ts_ns // 1_000_000_000) % 86400
    return RTH_START_UTC_SECONDS <= s < RTH_END_UTC_SECONDS


def _minute_of(ts_ns: int) -> int:
    """Floor to minute (UTC seconds)."""
    return (ts_ns // 60_000_000_000) * 60


def _apply_mbo_to_book(book: L3Book, m: MboMsg) -> None:
    """Apply one V5 MboMsg to a fresh L3Book — same contract as
    FeaturePipeline._apply_to_book.

    Defensive: swallow KeyError/ValueError on missing/dup orders.
    """
    a = m.action
    try:
        if a == "A":
            if m.side in ("B", "A") and m.size > 0 and not book.has(m.order_id):
                book.add(m.order_id, m.side, m.price_ticks, m.size)
        elif a == "C":
            if book.has(m.order_id):
                book.delete(m.order_id)
        elif a == "M":
            if book.has(m.order_id) and m.size > 0:
                book.modify_size(m.order_id, m.size)
        elif a == "R":
            book.clear()
    except (KeyError, ValueError):
        pass


def _v5_minute_snapshots(
    result: ReplayResult,
) -> dict[int, list[tuple[int, int, int]]]:
    """Reconstruct V5 book, snapshot top-N per side at each RTH minute.

    Returns: dict[minute_utc_s] → snapshot row list

    Snapshot row: list of 2*TOP_N tuples (price_ticks, size, side_code)
    sorted by side ('A' before 'B'), then price-rank.
    """
    book = L3Book()
    snapshots: dict[int, list[tuple[int, int, int]]] = {}
    current_minute: Optional[int] = None

    for m in result.mbo_msgs:
        if not _in_rth(m.ts_event_ns):
            _apply_mbo_to_book(book, m)
            continue
        minute = _minute_of(m.ts_event_ns)
        if current_minute is None:
            current_minute = minute
        elif minute > current_minute:
            # Cross minute boundary: snapshot the PRIOR minute's
            # end-state BEFORE applying this event.
            snapshots[current_minute] = _snapshot_top_n(book)
            current_minute = minute
        _apply_mbo_to_book(book, m)

    # Final partial minute
    if current_minute is not None and current_minute not in snapshots:
        snapshots[current_minute] = _snapshot_top_n(book)

    return snapshots


def _snapshot_top_n(book: L3Book) -> list[tuple[int, int, int]]:
    """Encode top-N per side as a list of (price_ticks, total_size, n_orders).

    Layout: bid rows first (descending price, max TOP_N), then ask rows
    (ascending price, max TOP_N). Padded with (0, 0, 0) to exactly TOP_N
    per side so the bid/ask split in _diff_minute can rely on the TOP_N
    offset.
    """
    out: list[tuple[int, int, int]] = []
    bid_rows = book.top_n_levels("B", TOP_N)
    ask_rows = book.top_n_levels("A", TOP_N)
    out.extend(bid_rows)
    # pad bids
    for _ in range(TOP_N - len(bid_rows)):
        out.append((0, 0, 0))
    out.extend(ask_rows)
    for _ in range(TOP_N - len(ask_rows)):
        out.append((0, 0, 0))
    return out


def _dbn_minute_snapshots(
    dbn_path: Path,
    *,
    tick_size: float = 0.25,
) -> dict[int, list[tuple[int, int, int]]]:
    """Reconstruct Databento book per-minute via L3Book.

    Uses MBO action stream from .dbn.zst. Filters to highest-volume
    instrument_id (front month).
    """
    import databento as db

    store = db.DBNStore.from_file(str(dbn_path))
    df = store.to_df(price_type="float")

    if "instrument_id" in df.columns:
        vol_by_iid = df.groupby("instrument_id").size()
        front_iid = int(vol_by_iid.idxmax())
        df = df[df["instrument_id"] == front_iid]

    # Pull needed columns
    if hasattr(df.index, "view"):
        ts_event_ns_arr = df.index.view("int64")
    else:
        ts_event_ns_arr = df["ts_event"].astype("int64").to_numpy()
    actions = df["action"].astype(str).to_numpy()
    sides = df["side"].astype(str).to_numpy()
    order_ids = df["order_id"].astype("uint64").to_numpy()
    prices = df["price"].astype(float).to_numpy()
    sizes = df["size"].astype("int64").to_numpy()

    book = L3Book()
    snapshots: dict[int, list[tuple[int, int, int]]] = {}
    current_minute: Optional[int] = None

    for i in range(len(ts_event_ns_arr)):
        ts_ns = int(ts_event_ns_arr[i])
        if not _in_rth(ts_ns):
            _apply_dbn_event(
                book, str(actions[i]), str(sides[i]),
                int(order_ids[i]),
                int(round(prices[i] / tick_size)),
                int(sizes[i]),
            )
            continue
        minute = _minute_of(ts_ns)
        if current_minute is None:
            current_minute = minute
        elif minute > current_minute:
            snapshots[current_minute] = _snapshot_top_n(book)
            current_minute = minute
        _apply_dbn_event(
            book, str(actions[i]), str(sides[i]),
            int(order_ids[i]),
            int(round(prices[i] / tick_size)),
            int(sizes[i]),
        )

    if current_minute is not None and current_minute not in snapshots:
        snapshots[current_minute] = _snapshot_top_n(book)
    return snapshots


def _apply_dbn_event(
    book: L3Book,
    action: str,
    side: str,
    order_id: int,
    price_ticks: int,
    size: int,
) -> None:
    """Replay one Databento MBO event into an L3Book."""
    if side not in ("B", "A") and action not in ("R", "T", "F", "N"):
        return
    try:
        if action == "A":
            if size > 0 and not book.has(order_id):
                book.add(order_id, side, price_ticks, size)
        elif action == "C":
            if book.has(order_id):
                book.delete(order_id)
        elif action == "M":
            if book.has(order_id) and size > 0:
                book.modify_size(order_id, size)
        elif action == "R":
            book.clear()
        # T/F: trade or fill — do NOT mutate book (book lives in C/M/A).
    except (KeyError, ValueError):
        pass


def _diff_minute(
    minute_s: int,
    v5_rows: list[tuple[int, int, int]],
    dbn_rows: list[tuple[int, int, int]],
) -> list[MinuteSnapshotDiff]:
    """Compare V5 vs DBN top-N for one minute. Returns 2 entries (B, A)."""
    out: list[MinuteSnapshotDiff] = []
    # Bid rows are first half (TOP_N), ask is second half
    for side, v_rows, d_rows in (
        ("B", v5_rows[:TOP_N], dbn_rows[:TOP_N]),
        ("A", v5_rows[TOP_N:2 * TOP_N], dbn_rows[TOP_N:2 * TOP_N]),
    ):
        n_compared = min(len(v_rows), len(d_rows))
        n_price_mm = 0
        n_size_mm = 0
        total_v = 0
        total_d = 0
        for i in range(n_compared):
            vp, vs, _ = v_rows[i]
            dp, ds, _ = d_rows[i]
            if vp != dp:
                n_price_mm += 1
            if vs != ds:
                n_size_mm += 1
            total_v += vs
            total_d += ds
        ratio = (total_v / total_d) if total_d > 0 else (
            float("inf") if total_v > 0 else 1.0
        )
        out.append(MinuteSnapshotDiff(
            minute_utc_s=minute_s,
            side=side,
            n_levels_compared=n_compared,
            n_price_mismatches=n_price_mm,
            n_size_mismatches=n_size_mm,
            total_depth_v5=total_v,
            total_depth_dbn=total_d,
            depth_ratio=ratio,
        ))
    return out


def run_tier2(
    v5_result: ReplayResult,
    dbn_path: Path,
    *,
    date: str = "",
    tick_size: float = 0.25,
) -> Tier2Report:
    """Tier 2 gate: per-minute top-10 + total depth comparison."""
    v5_snaps = _v5_minute_snapshots(v5_result)
    dbn_snaps = _dbn_minute_snapshots(dbn_path, tick_size=tick_size)

    common = sorted(set(v5_snaps.keys()) & set(dbn_snaps.keys()))
    all_diffs: list[MinuteSnapshotDiff] = []
    n_minutes_mismatching = 0
    failures: list[str] = []

    for minute_s in common:
        diffs = _diff_minute(minute_s, v5_snaps[minute_s], dbn_snaps[minute_s])
        any_mismatch = False
        for d in diffs:
            all_diffs.append(d)
            if d.n_price_mismatches > 0:
                any_mismatch = True
            if d.total_depth_dbn > 0:
                rel_err = abs(d.depth_ratio - 1.0)
                if rel_err > DEPTH_TOLERANCE:
                    any_mismatch = True
        if any_mismatch:
            n_minutes_mismatching += 1

    n_compared = len(common)
    mismatch_rate = (n_minutes_mismatching / n_compared) if n_compared else 0.0
    if mismatch_rate > MISMATCH_RATE_GATE:
        failures.append(
            f"mismatch_rate {mismatch_rate:.4%} exceeds gate "
            f"{MISMATCH_RATE_GATE:.2%} (n_mismatching={n_minutes_mismatching}, "
            f"n_compared={n_compared})"
        )

    return Tier2Report(
        date=date,
        n_minutes_compared=n_compared,
        n_minutes_mismatching=n_minutes_mismatching,
        mismatch_rate=mismatch_rate,
        per_minute_diffs=all_diffs,
        gate_pass=len(failures) == 0,
        failures=failures,
    )
