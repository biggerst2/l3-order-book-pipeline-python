"""V5 book module — chunk 3.

Provides:
  - L3Book: full per-order book (replacement for v5/translator/_minimal_book.py)
  - check_invariants: post-batch invariant checker per spec §4
  - BboRing: 50 ms ring buffer of BBO snapshots per spec §16 v2.1.1
"""
from v5.book.l3_book import L3Book, OrderState
from v5.book.invariants import (
    InvariantViolation,
    InvariantCode,
    check_invariants,
)
from v5.book.bbo_ring import BboRing, BboSnapshot

__all__ = [
    "L3Book",
    "OrderState",
    "InvariantViolation",
    "InvariantCode",
    "check_invariants",
    "BboRing",
    "BboSnapshot",
]
