"""Minimal L3 book stub for chunk 2.

The full L3 book lives in `v5/book/l3_book.py` (chunk 3). This stub
satisfies the `BookInterface` protocol the Translator depends on, with
just enough behavior for unit testing:

  - dict[order_id] → (side, price_ticks, size)
  - dict[(side, price_ticks)] → set[order_id]   (for cheap BBO lookup)

Chunk 3 will replace this with a SortedDict-backed L3 book that exposes
top-N levels, but the public interface here is what the Translator codes
against. Keeping it tiny keeps chunk-2 tests fully self-contained.

Spec §4 invariants are NOT all enforced here — that's chunk 3's job.
We only enforce the minimum needed for translator correctness:
  - delete() on an unknown order_id raises KeyError (no silent miss).
  - size=0 is rejected at add() (spec §4).
  - cross detection (would_cross) is exact, integer-tick.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Optional


@dataclass
class _Order:
    side: str            # 'B' or 'A'
    price_ticks: int
    size: int


class MinimalBook:
    """Tiny dict-backed L3 book for chunk-2 translator tests."""

    def __init__(self) -> None:
        self._orders: dict[int, _Order] = {}
        # level index: (side, price_ticks) → set[order_id]
        self._levels: dict[tuple[str, int], set[int]] = {}
        # best-bid / best-ask cache, recomputed lazily on level touch
        self._best_bid_dirty = True
        self._best_ask_dirty = True
        self._best_bid_ticks: Optional[int] = None
        self._best_ask_ticks: Optional[int] = None

    # ----- BookInterface -----
    def get_side(self, order_id: int) -> str:
        o = self._orders.get(order_id)
        return o.side if o is not None else "N"

    def get_size(self, order_id: int) -> int:
        o = self._orders.get(order_id)
        return o.size if o is not None else 0

    def get_price_ticks(self, order_id: int) -> int:
        o = self._orders.get(order_id)
        return o.price_ticks if o is not None else 0

    def has(self, order_id: int) -> bool:
        return order_id in self._orders

    def is_empty(self) -> bool:
        return not self._orders

    def add(self, order_id: int, side: str, price_ticks: int, size: int) -> None:
        if size <= 0:
            raise ValueError(f"add size must be > 0, got {size}")
        if side not in ("B", "A"):
            raise ValueError(f"side must be 'B' or 'A', got {side!r}")
        if order_id in self._orders:
            # Defensive: V5 contract is "no order_id collision".
            # Snapshot reconciliation upstream is expected to clear first.
            raise KeyError(f"order_id {order_id} already in book")
        self._orders[order_id] = _Order(side=side, price_ticks=int(price_ticks),
                                        size=int(size))
        self._levels.setdefault((side, int(price_ticks)), set()).add(order_id)
        if side == "B":
            self._best_bid_dirty = True
        else:
            self._best_ask_dirty = True

    def modify_size(self, order_id: int, size: int) -> None:
        if size <= 0:
            raise ValueError(f"modify_size size must be > 0, got {size}")
        o = self._orders[order_id]   # KeyError on unknown — desired
        o.size = int(size)
        # No level changes (price unchanged)

    def modify_price(self, order_id: int, price_ticks: int) -> None:
        o = self._orders[order_id]
        old_lvl = self._levels.get((o.side, o.price_ticks))
        if old_lvl is not None:
            old_lvl.discard(order_id)
            if not old_lvl:
                del self._levels[(o.side, o.price_ticks)]
        o.price_ticks = int(price_ticks)
        self._levels.setdefault((o.side, o.price_ticks), set()).add(order_id)
        if o.side == "B":
            self._best_bid_dirty = True
        else:
            self._best_ask_dirty = True

    def delete(self, order_id: int) -> None:
        o = self._orders.pop(order_id)  # KeyError on unknown
        lvl = self._levels.get((o.side, o.price_ticks))
        if lvl is not None:
            lvl.discard(order_id)
            if not lvl:
                del self._levels[(o.side, o.price_ticks)]
        if o.side == "B":
            self._best_bid_dirty = True
        else:
            self._best_ask_dirty = True

    def clear(self) -> None:
        self._orders.clear()
        self._levels.clear()
        self._best_bid_dirty = True
        self._best_ask_dirty = True
        self._best_bid_ticks = None
        self._best_ask_ticks = None

    # ----- BBO derived (for would_cross + tests) -----
    def best_bid_ticks(self) -> Optional[int]:
        if self._best_bid_dirty:
            bids = [p for (s, p) in self._levels.keys() if s == "B"]
            self._best_bid_ticks = max(bids) if bids else None
            self._best_bid_dirty = False
        return self._best_bid_ticks

    def best_ask_ticks(self) -> Optional[int]:
        if self._best_ask_dirty:
            asks = [p for (s, p) in self._levels.keys() if s == "A"]
            self._best_ask_ticks = min(asks) if asks else None
            self._best_ask_dirty = False
        return self._best_ask_ticks

    def would_cross(self, side: str, price_ticks: int) -> bool:
        """Would adding an order at (side, price_ticks) cross the book?

        Spec §3.5 / §5: a NEW bid at price >= current best_ask crosses;
        a NEW ask at price <= current best_bid crosses. Strict-LE/GE
        because at-touch is a same-side overlay (legal); cross is strict
        through the opposite touch.
        """
        if side == "B":
            ba = self.best_ask_ticks()
            return ba is not None and price_ticks >= ba
        elif side == "A":
            bb = self.best_bid_ticks()
            return bb is not None and price_ticks <= bb
        return False

    # ----- introspection -----
    def order_count(self) -> int:
        return len(self._orders)

    def snapshot_orders(self) -> list[tuple[int, str, int, int]]:
        """Return list of (order_id, side, price_ticks, size). For tests."""
        return [(oid, o.side, o.price_ticks, o.size) for oid, o in self._orders.items()]
