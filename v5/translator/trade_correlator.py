"""5 ms trade-window ring buffer for Fill / Cancel disambiguation.

Per spec v2.1 §16.1 (NEW in v2.1) and V4-bug #14:

> V4's `pipeline_v3_noncrossed.py` collapses Fills into Cancels at the
> LEVEL_RECONCILE layer ⇒ Layer 3 OFI Pearson ≈ −0.07.
> V5 separates 'F' (Fill) from 'C' (Cancel) at the translator layer.
> A 160 DELETE or size-decreasing CHANGE that arrives within a 5 ms
> window of a tid 150 Trade at the same price + resting-side is a Fill,
> not a Cancel.

State: a deque of `TradeRecord` ordered by insertion ts. Lookup is keyed
by (price_ticks, resting_side) within a ±window of the lookup ts —
NOT by resting_order_id, because the 160 batch may emit the DELETE
*before* the linkage from order_id to side+price is established (the
order may have been added in the same batch's earlier 'A').

Eviction is purely insertion-order: on register, prune any TradeRecord
whose ts is older than (latest_inserted_ts - window). Determinism: no
wall-clock anywhere.

Spec references:
    §16.1 OFI 6-term decomposition (motivates F/C separation)
    §3    Event reconstruction algorithm (uses trade_correlator.lookup)
    §14   Determinism (no wall-clock)
"""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from typing import Optional


# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
DEFAULT_WINDOW_NS: int = 20_000_000   # 20 ms (spec v2.2 §3, was 5 ms in v2.1)
# Empirical sweep on 5-11 + 5-14 (reports/diagnostics/v5_ofi_window_sweep.csv):
# per-term fill_X Pearson vs Databento improves significantly with wider window:
#   1ms  → fill_bid 0.37-0.57  (too tight, misses real fills)
#   5ms  → fill_bid 0.43-0.61  (V2.1 default; insufficient)
#   20ms → fill_bid 0.62-0.71  (V2.2 default; balanced)
#   50ms → fill_bid 0.77-0.81  (best per-term, but false-positive risk)
# Note: composite OFI Pearson is INVARIANT to this window (algebraic identity:
# V4's collapsed cancel = V5's cancel+fill, both contribute same sign to OFI).
# Window matters for per-fill features (effective_spread, fill_rate), NOT OFI.
DEFAULT_RING_CAPACITY: int = 8192    # ~5000 events/5ms peak + slack


# ---------------------------------------------------------------------------
# TradeRecord
# ---------------------------------------------------------------------------
@dataclass
class TradeRecord:
    """One tid 150 Trade event, registered for upcoming F/C correlation.

    Fields:
        ts_ns: matching-engine ts of the trade (int64 ns).
        price_ticks: integer-tick trade price.
        aggressor_side: 'B' if BUY aggressor, 'A' if SELL.
        resting_side: opposite of aggressor — this is the side that LOSES
                      a resting order to the fill, and is what 160's
                      DELETE/CHANGE will be on.
        size: original trade size in contracts.
        resting_order_id: from tid 150.exchange_order_id (may be 0/missing).
        consumed_size: partial-fill tracker. Starts 0; lookup() returns this
                       record while consumed_size < size; consume(n) adds.
                       Record is evicted from the ring when consumed_size
                       >= size (so subsequent 160 events at the same price
                       cannot accidentally match a stale fully-filled trade).
    """
    ts_ns: int
    price_ticks: int
    aggressor_side: str    # 'B' or 'A'
    resting_side: str      # opposite of aggressor
    size: int
    resting_order_id: int = 0
    consumed_size: int = 0

    @property
    def remaining(self) -> int:
        return self.size - self.consumed_size


# ---------------------------------------------------------------------------
# TradeCorrelator
# ---------------------------------------------------------------------------
class TradeCorrelator:
    """Ring buffer of recent trades for Fill / Cancel disambiguation.

    Single-product (caller is expected to maintain one per symbol).
    Not thread-safe; the translator is single-threaded.
    """

    def __init__(
        self,
        window_ns: int = DEFAULT_WINDOW_NS,
        capacity: int = DEFAULT_RING_CAPACITY,
    ):
        if window_ns <= 0:
            raise ValueError(f"window_ns must be > 0, got {window_ns}")
        self._window_ns: int = int(window_ns)
        # deque with bounded maxlen so a runaway producer can't grow
        # memory unbounded. capacity is generous; we additionally evict
        # by ts on register().
        self._ring: deque[TradeRecord] = deque(maxlen=int(capacity))

    # ----- introspection (for tests + telemetry) -----
    def __len__(self) -> int:
        return len(self._ring)

    @property
    def window_ns(self) -> int:
        return self._window_ns

    def snapshot(self) -> list[TradeRecord]:
        """Return a shallow list copy. For tests only — TradeRecord is
        a mutable dataclass; do NOT mutate via this list."""
        return list(self._ring)

    # ----- mutation -----
    def register(self, rec: TradeRecord) -> None:
        """Append `rec` and evict any older-than-window entries.

        Eviction reference point is rec.ts_ns (the insertion ts), NOT
        wall-clock. Spec §14.
        """
        cutoff = rec.ts_ns - self._window_ns
        # Pop fully-consumed AND too-old entries from the LEFT (oldest).
        # We could keep partial-fills slightly longer but the spec says
        # 5ms is the absolute window; anything older is a different event.
        while self._ring and self._ring[0].ts_ns < cutoff:
            self._ring.popleft()
        self._ring.append(rec)

    def lookup(
        self,
        ts_ns: int,
        price_ticks: int,
        resting_side: str,
        within_window_ns: Optional[int] = None,
    ) -> Optional[TradeRecord]:
        """Find an unconsumed TradeRecord matching (price, side) within
        ±window of `ts_ns`.

        Returns the OLDEST matching record with `remaining > 0` (FIFO so
        partial-fill chains stay deterministic).

        NOTE keyed by price + resting_side, NOT by resting_order_id —
        the linkage from 160's exchange_order_id to side may not yet be
        known at lookup time (e.g. the order was added earlier in the
        same 160 batch and not yet committed to the book).
        """
        win = self._window_ns if within_window_ns is None else int(within_window_ns)
        lo = ts_ns - win
        hi = ts_ns + win
        for rec in self._ring:
            if rec.remaining <= 0:
                continue
            if rec.ts_ns < lo or rec.ts_ns > hi:
                continue
            if rec.price_ticks != price_ticks:
                continue
            if rec.resting_side != resting_side:
                continue
            return rec
        return None

    def consume(self, rec: TradeRecord, size: int) -> None:
        """Mark `size` contracts of `rec` consumed by a Fill.

        Once `consumed_size >= size`, the record is evicted from the
        ring so subsequent 160 events cannot accidentally re-match it.
        """
        if size <= 0:
            return
        rec.consumed_size += int(size)
        if rec.consumed_size >= rec.size:
            # Evict from ring. deque.remove is O(n) but the ring is
            # always small (~tens of entries in normal traffic).
            try:
                self._ring.remove(rec)
            except ValueError:
                pass  # already evicted (e.g. by age)

    def evict_older_than(self, ts_ns: int) -> int:
        """Evict all records with ts_ns < (ts_ns - window). Returns count.

        Called by the translator at the END of each UpdateGroup to keep
        the ring pruned even when no new trade has been registered.
        Determinism preserved — ts comes from the UpdateGroup, not clock.
        """
        cutoff = ts_ns - self._window_ns
        n = 0
        while self._ring and self._ring[0].ts_ns < cutoff:
            self._ring.popleft()
            n += 1
        return n
