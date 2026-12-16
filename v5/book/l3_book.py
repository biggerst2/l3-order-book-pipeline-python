"""L3Book — full per-order order book per spec §4.

Replaces the stub `v5/translator/_minimal_book.py`. Implements the
`BookInterface` Protocol defined in `v5/translator/rithmic_to_dbn.py` so
it is a drop-in replacement.

State (spec §4):
  - orders: dict[order_id → OrderState(side, price_ticks, size)]
  - bid_levels: SortedDict[price_ticks → set[order_id]]  (max key = best bid)
  - ask_levels: SortedDict[price_ticks → set[order_id]]  (min key = best ask)

Performance:
  - Cached best_bid_ticks / best_ask_ticks scalars; O(1) read.
  - O(log N) add/delete via SortedDict.

Determinism:
  - Level iteration always via SortedDict keys (deterministic).
  - Within-level iteration via sorted(set_) — never raw set iteration in
    any state-affecting path.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

from sortedcontainers import SortedDict


@dataclass
class OrderState:
    """Per-order state. Mutable so modify_size is in-place."""
    side: str             # 'B' or 'A'
    price_ticks: int
    size: int


class L3Book:
    """Full L3 order book.

    Drop-in replacement for `MinimalBook`. Satisfies the
    `BookInterface` Protocol in `v5/translator/rithmic_to_dbn.py`.
    """

    __slots__ = (
        "_orders",
        "_bid_levels",
        "_ask_levels",
        "_best_bid_ticks",
        "_best_ask_ticks",
    )

    def __init__(self) -> None:
        self._orders: dict[int, OrderState] = {}
        # SortedDict[price_ticks → set[order_id]]
        # Bid: max key is best (iterate keys()[-1])
        # Ask: min key is best (iterate keys()[0])
        self._bid_levels: SortedDict = SortedDict()
        self._ask_levels: SortedDict = SortedDict()
        self._best_bid_ticks: Optional[int] = None
        self._best_ask_ticks: Optional[int] = None

    # ------------------------------------------------------------------
    # BookInterface — getters
    # ------------------------------------------------------------------
    def get_side(self, order_id: int) -> str:
        o = self._orders.get(order_id)
        return o.side if o is not None else "N"

    def get_size(self, order_id: int) -> int:
        o = self._orders.get(order_id)
        return o.size if o is not None else 0

    def get_price_ticks(self, order_id: int) -> int:
        o = self._orders.get(order_id)
        # Match MinimalBook convention: 0 on unknown (Protocol returns int,
        # not Optional). Spec task notes -1 as alternative, but MinimalBook
        # returns 0 and chunk-2 tests rely on that; we keep parity.
        return o.price_ticks if o is not None else 0

    def has(self, order_id: int) -> bool:
        return order_id in self._orders

    def is_empty(self) -> bool:
        return not self._orders

    # ------------------------------------------------------------------
    # BookInterface — mutations
    # ------------------------------------------------------------------
    def add(self, order_id: int, side: str, price_ticks: int, size: int) -> None:
        if size <= 0:
            raise ValueError(f"add size must be > 0, got {size}")
        if side not in ("B", "A"):
            raise ValueError(f"side must be 'B' or 'A', got {side!r}")
        if order_id in self._orders:
            raise KeyError(f"order_id {order_id} already in book")

        p = int(price_ticks)
        self._orders[order_id] = OrderState(side=side, price_ticks=p, size=int(size))
        levels = self._bid_levels if side == "B" else self._ask_levels
        bucket = levels.get(p)
        if bucket is None:
            levels[p] = {order_id}
            self._update_best_on_level_added(side, p)
        else:
            bucket.add(order_id)

    def modify_size(self, order_id: int, size: int) -> None:
        if size <= 0:
            raise ValueError(f"modify_size size must be > 0, got {size}")
        o = self._orders[order_id]  # KeyError on unknown
        o.size = int(size)
        # Level membership unchanged (price unchanged), BBO unchanged.

    def modify_price(self, order_id: int, price_ticks: int) -> None:
        """Move order to new price level.

        Spec §3 emits C+A explicitly so the Translator never calls this on
        the hot path. Kept for completeness + tests.
        """
        o = self._orders[order_id]
        new_p = int(price_ticks)
        if new_p == o.price_ticks:
            return  # no-op

        side = o.side
        old_p = o.price_ticks
        levels = self._bid_levels if side == "B" else self._ask_levels

        # Remove from old level
        old_bucket = levels.get(old_p)
        if old_bucket is not None:
            old_bucket.discard(order_id)
            if not old_bucket:
                del levels[old_p]
                self._update_best_on_level_removed(side, old_p)

        # Add to new level
        new_bucket = levels.get(new_p)
        if new_bucket is None:
            levels[new_p] = {order_id}
            self._update_best_on_level_added(side, new_p)
        else:
            new_bucket.add(order_id)

        o.price_ticks = new_p

    def delete(self, order_id: int) -> None:
        o = self._orders.pop(order_id)  # KeyError on unknown — same as MinimalBook
        side = o.side
        p = o.price_ticks
        levels = self._bid_levels if side == "B" else self._ask_levels
        bucket = levels.get(p)
        if bucket is not None:
            bucket.discard(order_id)
            if not bucket:
                del levels[p]
                self._update_best_on_level_removed(side, p)

    def clear(self) -> None:
        self._orders.clear()
        self._bid_levels.clear()
        self._ask_levels.clear()
        self._best_bid_ticks = None
        self._best_ask_ticks = None

    # ------------------------------------------------------------------
    # BookInterface — BBO + cross detection
    # ------------------------------------------------------------------
    def best_bid_ticks(self) -> Optional[int]:
        return self._best_bid_ticks

    def best_ask_ticks(self) -> Optional[int]:
        return self._best_ask_ticks

    def would_cross(self, side: str, price_ticks: int) -> bool:
        """Would a NEW order at (side, price_ticks) cross the book?

        Per chunk-2 contract: strict >=/<=. At-touch is NOT a cross
        (legal same-side overlay scenario); strictly through is a cross.

        Matches MinimalBook.would_cross exactly.
        """
        if side == "B":
            ba = self._best_ask_ticks
            return ba is not None and price_ticks >= ba
        if side == "A":
            bb = self._best_bid_ticks
            return bb is not None and price_ticks <= bb
        return False

    # ------------------------------------------------------------------
    # BookInterface — introspection
    # ------------------------------------------------------------------
    def snapshot_orders(self) -> list[tuple[int, str, int, int]]:
        """Deterministic enumeration: ordered by (side, price_ticks, order_id).

        Returns list of (order_id, side, price_ticks, size) tuples, matching
        the Protocol signature in `v5/translator/rithmic_to_dbn.py`. Used
        by snapshot_reconciler diffing and tier-2 monitoring.

        Sort order: 'A' < 'B' lexicographically; within side, ascending
        price_ticks; within price, ascending order_id. Stable across runs.
        """
        out: list[tuple[int, str, int, int]] = []
        # Asks first (lex order 'A'<'B'), ascending price
        for p in self._ask_levels.keys():
            bucket = self._ask_levels[p]
            for oid in sorted(bucket):
                o = self._orders[oid]
                out.append((oid, "A", o.price_ticks, o.size))
        # Bids next, ascending price
        for p in self._bid_levels.keys():
            bucket = self._bid_levels[p]
            for oid in sorted(bucket):
                o = self._orders[oid]
                out.append((oid, "B", o.price_ticks, o.size))
        return out

    # ------------------------------------------------------------------
    # Extras
    # ------------------------------------------------------------------
    def order_count(self) -> int:
        return len(self._orders)

    def level_size(self, side: str, price_ticks: int) -> int:
        """Return total resting size at a specific (side, price) level, or 0.

        Added 2026-05-19 for Path A `depth_exhausted_side_stale` — caller
        passes a STALE price (from a prior BboRing snapshot) and asks how
        much depth the L3Book currently has at that exact level.

        side: 'B' or 'A'. Anything else returns 0.
        """
        if side == "B":
            levels = self._bid_levels
        elif side == "A":
            levels = self._ask_levels
        else:
            return 0
        bucket = levels.get(int(price_ticks))
        if bucket is None:
            return 0
        total = 0
        for oid in bucket:
            total += self._orders[oid].size
        return total

    def top_n_levels(
        self, side: str, n: int
    ) -> list[tuple[int, int, int]]:
        """Return up to n top levels as (price_ticks, total_size, n_orders).

        For tier-2 reconciliation (top-10 vs Databento check).
        - side='B': best bid first (descending price)
        - side='A': best ask first (ascending price)
        """
        if side == "B":
            levels = self._bid_levels
            # SortedDict.keys() is ascending; reverse for descending bids
            keys = list(levels.keys())[-n:][::-1] if n > 0 else []
        elif side == "A":
            levels = self._ask_levels
            keys = list(levels.keys())[:n]
        else:
            raise ValueError(f"side must be 'B' or 'A', got {side!r}")

        out: list[tuple[int, int, int]] = []
        for p in keys:
            bucket = levels[p]
            total = 0
            for oid in bucket:
                total += self._orders[oid].size
            out.append((p, total, len(bucket)))
        return out

    # ------------------------------------------------------------------
    # Internal — best-bid / best-ask incremental updates (O(log N))
    # ------------------------------------------------------------------
    def _update_best_on_level_added(self, side: str, price_ticks: int) -> None:
        if side == "B":
            if self._best_bid_ticks is None or price_ticks > self._best_bid_ticks:
                self._best_bid_ticks = price_ticks
        else:  # 'A'
            if self._best_ask_ticks is None or price_ticks < self._best_ask_ticks:
                self._best_ask_ticks = price_ticks

    def _update_best_on_level_removed(self, side: str, price_ticks: int) -> None:
        """A level was just dropped — recompute side's best if affected."""
        if side == "B":
            if self._best_bid_ticks == price_ticks:
                if self._bid_levels:
                    # SortedDict ascending → last key is max
                    self._best_bid_ticks = self._bid_levels.keys()[-1]
                else:
                    self._best_bid_ticks = None
        else:  # 'A'
            if self._best_ask_ticks == price_ticks:
                if self._ask_levels:
                    self._best_ask_ticks = self._ask_levels.keys()[0]
                else:
                    self._best_ask_ticks = None
