"""FeatureFrame — per-second feature row.

One FeatureFrame is emitted per 1-second wall-clock bucket (boundary at
floor-to-second of `ts_event_ns`). It captures:

  - **L1 snapshot at bar-end**: best bid/ask in ticks, depth at top, mid,
    quoted spread, top-of-book imbalance. None on either side means the
    book had no quote on that side at bar emission time.

  - **OFI 6-term decomposition (spec §16.1)**: separate accumulators for
    arrive / cancel / fill on each side, plus the derived signed `ofi_1s`.
    Positive = bullish (net buying pressure) per §16.1 sign convention.

  - **Trade aggregates**: count, total volume, buy/sell volume split by
    aggressor side, signed `trade_delta`.

  - **Bar OHLC**: first/high/low/last trade price in ticks within this
    second. All four None if no trades printed.

  - **Health flags**: `in_blackout` set if any input MboMsg in this bar
    carried `F_PUBLISHER_SPECIFIC`; `n_events` total MboMsg processed.

Frozen + slots = immutable + low memory. The pipeline emits ~one of these
per second × ~6.5 RTH hours = 23,400 frames/day per symbol — modest, but
the per-instance saving still matters at multi-product scale.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Optional


@dataclass(frozen=True, slots=True)
class FeatureFrame:
    """Per-second feature row matching the production smooth5 contract."""

    # Bar identity
    ts_event_ns: int                       # second boundary (floor to second)
    symbol: str

    # L1 features (snapshot at bar end)
    bid_ticks: Optional[int]
    ask_ticks: Optional[int]
    bid_size: int
    ask_size: int
    mid_ticks: Optional[float]             # (bid + ask) / 2.0 — float (half-ticks)
    quoted_spread_ticks: Optional[int]
    book_imbalance: Optional[float]        # (bid_size - ask_size) / (bid_size + ask_size)

    # OFI 6-term decomposition (§16.1)
    arrive_bid: int
    cancel_bid: int
    fill_bid: int
    arrive_ask: int
    cancel_ask: int
    fill_ask: int
    ofi_1s: int

    # Trade features
    trade_count: int
    trade_volume: int
    buy_volume: int
    sell_volume: int
    trade_delta: int                       # buy_volume - sell_volume

    # Bar OHLC (in ticks, from trades only)
    open_ticks: Optional[int]
    high_ticks: Optional[int]
    low_ticks: Optional[int]
    close_ticks: Optional[int]

    # Health flags
    in_blackout: bool
    n_events: int

    # ------------------------------------------------------------------
    # Path A depth-exhaustion features (added 2026-05-19).
    # See: reports/v5_existing_features_depth_signal_audit_20260519.md
    #
    # The canonical pipeline (`mbo_feature_pipeline_v3_noncrossed.py`) emits
    # `best_bid_size==0`/`best_ask_size==0` on ~60-80% of bars during active
    # RTH because of an F_LAST PRICE-OVERLAY mechanic: it reports a STALE
    # bid/ask price (last settled BBO) but a FRESH level depth queried at
    # that stale price — so when the stale level has been drained between
    # settled snapshots, depth reads 0 even though the book has plenty of
    # depth at the now-current best.
    #
    # `depth_exhausted_side` is the literal interpretation of the audit's
    # recommendation: read CURRENT L3 book BBO + depth at bar-end. With
    # V5's coherent L3Book (`_update_best_on_level_removed` always advances
    # to next non-empty level), this is mathematically always 0 — the
    # feature exists to make that fact explicit and to be measured against
    # canonical for HARD GATE evaluation.
    #
    # `depth_exhausted_side_stale` is the diagnostic stretch implementation:
    # it captures the PREVIOUS BboRing snapshot's price and queries the
    # current L3Book's level depth at that stale price. This is the
    # closest in-V5 analogue to canonical's F_LAST PRICE-overlay mechanic.
    #
    # Semantics (both):
    #   +1  → ask side has 0 depth at the reported price (bullish: no sellers)
    #   −1  → bid side has 0 depth at the reported price (bearish: no buyers)
    #    0  → both sides have non-zero depth at the reported price
    # ------------------------------------------------------------------
    depth_exhausted_side: int = 0
    depth_exhausted_side_stale: int = 0
