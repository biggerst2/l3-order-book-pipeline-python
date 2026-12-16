"""Post-batch invariant checker per spec §4.

Pure-functional checker — returns a list of violations, never raises.
Caller (Translator, daemon) decides recovery action (snapshot re-request,
telemetry alert, etc.).

Invariants checked (spec §4 plus cross-consistency):
  1. ZERO_SIZE_ORDER:        no order with size == 0 in book.orders
  2. EMPTY_LEVEL:            no price level mapped to an empty Set[order_id]
  3. CROSSED_BOOK:           best_bid_ticks >= best_ask_ticks (only if both present)
  4. CROSS_SIDE_ORDER:       order_id appears in BOTH bid_levels and ask_levels
  5. CROSS_CONSISTENCY:      orders[oid].side='B'/price=P  →  oid must be in
                             bid_levels[P]; same for asks. Detects corruption
                             between primary dict and indexed levels.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import TYPE_CHECKING

if TYPE_CHECKING:  # avoid import cycle at runtime
    from v5.book.l3_book import L3Book


class InvariantCode(str, Enum):
    ZERO_SIZE_ORDER = "ZERO_SIZE_ORDER"
    EMPTY_LEVEL = "EMPTY_LEVEL"
    CROSSED_BOOK = "CROSSED_BOOK"
    CROSS_SIDE_ORDER = "CROSS_SIDE_ORDER"
    CROSS_CONSISTENCY = "CROSS_CONSISTENCY"


@dataclass(frozen=True)
class InvariantViolation:
    code: InvariantCode
    description: str
    affected_order_ids: tuple[int, ...] = field(default_factory=tuple)


def check_invariants(book: "L3Book") -> list[InvariantViolation]:
    """Return list of violations. Empty list = healthy book.

    Pure read-only — never mutates `book`.
    """
    violations: list[InvariantViolation] = []

    # Access internals — we live in the same package so this is fine.
    orders = book._orders                      # type: ignore[attr-defined]
    bid_levels = book._bid_levels              # type: ignore[attr-defined]
    ask_levels = book._ask_levels              # type: ignore[attr-defined]

    # 1. Zero-size orders
    zero_oids: list[int] = []
    for oid, o in orders.items():
        if o.size == 0:
            zero_oids.append(oid)
    if zero_oids:
        zero_oids.sort()
        violations.append(InvariantViolation(
            code=InvariantCode.ZERO_SIZE_ORDER,
            description=f"{len(zero_oids)} order(s) with size==0",
            affected_order_ids=tuple(zero_oids),
        ))

    # 2. Empty levels
    empty_bid_prices = [p for p in bid_levels.keys() if not bid_levels[p]]
    empty_ask_prices = [p for p in ask_levels.keys() if not ask_levels[p]]
    if empty_bid_prices or empty_ask_prices:
        violations.append(InvariantViolation(
            code=InvariantCode.EMPTY_LEVEL,
            description=(
                f"empty levels: bid={sorted(empty_bid_prices)} "
                f"ask={sorted(empty_ask_prices)}"
            ),
            affected_order_ids=(),
        ))

    # 3. Crossed book (only meaningful when both sides exist)
    bb = book.best_bid_ticks()
    ba = book.best_ask_ticks()
    if bb is not None and ba is not None and bb >= ba:
        violations.append(InvariantViolation(
            code=InvariantCode.CROSSED_BOOK,
            description=f"best_bid_ticks={bb} >= best_ask_ticks={ba}",
            affected_order_ids=(),
        ))

    # 4. Cross-side order (oid in both bid_levels and ask_levels)
    bid_oids: set[int] = set()
    for p in bid_levels.keys():
        bid_oids.update(bid_levels[p])
    ask_oids: set[int] = set()
    for p in ask_levels.keys():
        ask_oids.update(ask_levels[p])
    both = sorted(bid_oids & ask_oids)
    if both:
        violations.append(InvariantViolation(
            code=InvariantCode.CROSS_SIDE_ORDER,
            description=f"{len(both)} order_id(s) in both bid_levels and ask_levels",
            affected_order_ids=tuple(both),
        ))

    # 5. Cross-consistency: primary dict ↔ indexed levels
    inconsistent: list[int] = []
    for oid, o in orders.items():
        if o.side == "B":
            bucket = bid_levels.get(o.price_ticks)
            if bucket is None or oid not in bucket:
                inconsistent.append(oid)
        elif o.side == "A":
            bucket = ask_levels.get(o.price_ticks)
            if bucket is None or oid not in bucket:
                inconsistent.append(oid)
        else:
            # invalid side stored — also a consistency failure
            inconsistent.append(oid)
    # Also check the inverse: every oid in a level must exist in orders
    # with matching (side, price).
    for p in bid_levels.keys():
        for oid in bid_levels[p]:
            o = orders.get(oid)
            if o is None or o.side != "B" or o.price_ticks != p:
                inconsistent.append(oid)
    for p in ask_levels.keys():
        for oid in ask_levels[p]:
            o = orders.get(oid)
            if o is None or o.side != "A" or o.price_ticks != p:
                inconsistent.append(oid)
    if inconsistent:
        inconsistent_sorted = sorted(set(inconsistent))
        violations.append(InvariantViolation(
            code=InvariantCode.CROSS_CONSISTENCY,
            description=(
                f"{len(inconsistent_sorted)} order(s) inconsistent between "
                "orders dict and indexed levels"
            ),
            affected_order_ids=tuple(inconsistent_sorted),
        ))

    return violations
