"""Helpers for v5/features tests — synthesize MboMsg sequences."""
from __future__ import annotations

from typing import Optional

from v5.translator.mbo_msg import MboMsg


def mk_msg(
    *,
    action: str,
    side: str,
    size: int,
    ts: int,
    order_id: int = 0,
    price_ticks: int = 100,
    flags: int = 0,
    intra_seq: int = 0,
    ts_recv_ns: Optional[int] = None,
) -> MboMsg:
    """Concise MboMsg builder for OFI / pipeline tests."""
    return MboMsg(
        action=action,
        side=side,
        order_id=order_id,
        price_ticks=price_ticks,
        size=size,
        ts_event_ns=ts,
        ts_recv_ns=ts_recv_ns if ts_recv_ns is not None else ts,
        intra_seq=intra_seq,
        flags=flags,
    )
