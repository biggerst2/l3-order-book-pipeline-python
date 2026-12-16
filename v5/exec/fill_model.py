"""fill_model — batch fill simulator per spec v2.1 §10.

batch_fill(side, qty, t_decision_ns, book_state) → fill_price_ticks

Touch + linear-impact model:
    bbo = book_state.bbo_at(t_decision_ns + 1_000_000)   # +1 ms routing latency
    if side == 'BUY':  touch, depth = bbo.ask_ticks, bbo.ask_size
    else:              touch, depth = bbo.bid_ticks, bbo.bid_size
    excess = max(0, qty - depth)
    impact_ticks = ceil(excess / DEPTH_DECAY_CONTRACTS)
    sign = +1 if BUY else -1
    return touch + impact_ticks * sign

DEPTH_DECAY_CONTRACTS = 50 for Phase 0 NQ RTH. Calibrated in Phase 1
shadow per spec §10.

Stub mode (`slippage_stub=True`): returns just touch (no impact term).
Used during Phase 0 until live data calibrates the impact constant.
"""
from __future__ import annotations

from dataclasses import dataclass
from math import ceil
from typing import Optional, Protocol


DEPTH_DECAY_CONTRACTS_DEFAULT = 50  # NQ RTH starting value per spec §10
ROUTING_LATENCY_NS = 1_000_000      # +1 ms per spec §10


# ---------------------------------------------------------------------------
class _BboStateInterface(Protocol):
    """Protocol implemented by both `v5.book.bbo_ring.BboRing` (via
    `bbo_at` adapter) and any test double providing a BBO snapshot at a
    given timestamp.
    """
    def bbo_at(self, t_ns: int): ...


@dataclass(frozen=True)
class FillResult:
    """Decomposed fill price for diagnostics.

    fill_ticks: final price in ticks.
    touch_ticks: BBO touch used.
    impact_ticks: signed impact above touch (+ for BUY, - for SELL).
    excess_qty: max(0, qty - depth_at_touch).
    bbo_age_ns: t_decision_ns - bbo.ts_event_ns. Negative if BBO is in
                the future (synthetic timestamps); diagnostic only.
    """
    fill_ticks: int
    touch_ticks: int
    impact_ticks: int
    excess_qty: int
    bbo_age_ns: int


def batch_fill(
    side: str,
    qty: int,
    t_decision_ns: int,
    book_state: _BboStateInterface,
    *,
    slippage_stub: bool = False,
    depth_decay_contracts: int = DEPTH_DECAY_CONTRACTS_DEFAULT,
    routing_latency_ns: int = ROUTING_LATENCY_NS,
) -> Optional[FillResult]:
    """Compute the batch fill price for one decision.

    Returns None if no BBO exists at the decision time (caller should
    treat as "no fill"; this is the equivalent of live receiving a stale
    BBO and the gating layer dropping the order).

    Args:
        side: 'BUY' or 'SELL'. Case-insensitive.
        qty: order quantity in contracts (>0).
        t_decision_ns: matching-engine ts at which router fired.
        book_state: object with `bbo_at(t_ns)` returning a BboSnapshot
                    or None.
        slippage_stub: if True, return touch (no impact term).
        depth_decay_contracts: contracts of depth eaten per tick of
                               impact. Default 50 for NQ RTH.
        routing_latency_ns: ns added to t_decision_ns before BBO lookup.
                            Default +1 ms per spec §10.
    """
    if qty <= 0:
        raise ValueError(f"qty must be > 0, got {qty}")
    if depth_decay_contracts <= 0:
        raise ValueError(
            f"depth_decay_contracts must be > 0, got {depth_decay_contracts}"
        )

    side_u = side.upper()
    if side_u not in ("BUY", "SELL"):
        raise ValueError(f"side must be 'BUY' or 'SELL', got {side!r}")

    lookup_ts = int(t_decision_ns) + int(routing_latency_ns)
    bbo = book_state.bbo_at(lookup_ts)
    if bbo is None:
        return None

    if side_u == "BUY":
        touch = bbo.ask_ticks
        depth = int(bbo.ask_size)
        sign = +1
    else:
        touch = bbo.bid_ticks
        depth = int(bbo.bid_size)
        sign = -1

    if touch is None:
        return None

    excess = max(0, int(qty) - depth)
    if slippage_stub:
        impact_ticks = 0
    else:
        impact_ticks = ceil(excess / depth_decay_contracts)
    fill_ticks = int(touch) + impact_ticks * sign
    bbo_age_ns = lookup_ts - int(bbo.ts_event_ns)

    return FillResult(
        fill_ticks=fill_ticks,
        touch_ticks=int(touch),
        impact_ticks=impact_ticks * sign,
        excess_qty=excess,
        bbo_age_ns=bbo_age_ns,
    )


# ---------------------------------------------------------------------------
# Convenience adapter: wrap a BboRing as a _BboStateInterface
# ---------------------------------------------------------------------------
class BboRingBookState:
    """Adapter so a `v5.book.bbo_ring.BboRing` satisfies _BboStateInterface."""
    __slots__ = ("_ring",)

    def __init__(self, bbo_ring) -> None:
        self._ring = bbo_ring

    def bbo_at(self, t_ns: int):
        return self._ring.lookup(int(t_ns))
