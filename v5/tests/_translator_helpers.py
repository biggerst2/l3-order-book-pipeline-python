"""Helpers for v5 translator tests.

Builds synthetic UpdateGroups holding fake-proto messages with just the
fields the translator reads. Avoids constructing real protobuf wire
bytes (already covered in chunk 1 parser tests).
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional

from v5.parser.proto_dispatch import V5IRMsg
from v5.sequencer.atomic_batcher import UpdateGroup


# --------- fake proto stubs ---------
@dataclass
class FakeDboProto:
    """Mimics depth_by_order_pb2.DepthByOrder for parallel-arrays."""
    update_type: list[int] = field(default_factory=list)
    transaction_type: list[int] = field(default_factory=list)
    depth_price: list[float] = field(default_factory=list)
    prev_depth_price: list[float] = field(default_factory=list)
    prev_depth_price_flag: list[bool] = field(default_factory=list)
    depth_size: list[int] = field(default_factory=list)
    depth_order_priority: list[int] = field(default_factory=list)
    exchange_order_id: list[str] = field(default_factory=list)

    def add_event(self, ut: int, txn: int, price: float, size: int,
                  oid, prev_price: float = 0.0, prev_flag: bool = False,
                  priority: int = 0):
        self.update_type.append(ut)
        self.transaction_type.append(txn)
        self.depth_price.append(float(price))
        self.depth_size.append(int(size))
        self.prev_depth_price.append(float(prev_price))
        self.prev_depth_price_flag.append(bool(prev_flag))
        self.depth_order_priority.append(int(priority))
        self.exchange_order_id.append(str(oid))


@dataclass
class FakeLastTradeProto:
    trade_price: float = 0.0
    trade_size: int = 0
    aggressor: int = 0
    exchange_order_id: str = ""
    aggressor_exchange_order_id: str = ""
    is_snapshot: bool = False
    presence_bits: int = 0


@dataclass
class FakeSnapshotProto:
    """Mimics ResponseDepthByOrderSnapshot."""
    depth_side: list = field(default_factory=list)        # "B"/"A" strings
    depth_price: list[float] = field(default_factory=list)
    depth_size: list[int] = field(default_factory=list)
    depth_order_priority: list[int] = field(default_factory=list)
    exchange_order_id: list[str] = field(default_factory=list)

    def add_order(self, side: str, price: float, size: int, oid,
                  priority: int = 0):
        self.depth_side.append(side)
        self.depth_price.append(float(price))
        self.depth_size.append(int(size))
        self.depth_order_priority.append(int(priority))
        self.exchange_order_id.append(str(oid))


@dataclass
class FakeBboProto:
    bid_price: float = 0.0
    bid_size: int = 0
    ask_price: float = 0.0
    ask_size: int = 0


# --------- builders ---------
def make_v5irmsg(template_id: int, raw, *, ts: int, recv: Optional[int] = None,
                 symbol: str = "NQM6", exchange: str = "CME",
                 template_name: str = "") -> V5IRMsg:
    return V5IRMsg(
        template_id=template_id,
        template_name=template_name or f"tid{template_id}",
        ts_event_ns=ts,
        ts_recv_ns=recv if recv is not None else ts,
        symbol=symbol,
        exchange=exchange,
        raw=raw,
    )


def make_dbo_group(proto: FakeDboProto, *, ts: int, group_seq: int = 0,
                   recv: Optional[int] = None) -> UpdateGroup:
    member = make_v5irmsg(160, proto, ts=ts, recv=recv)
    return UpdateGroup(
        template_id=160, symbol="NQM6", exchange="CME",
        members=(member,), group_ts_event_ns=ts, group_seq=group_seq,
    )


def make_trade_group(proto: FakeLastTradeProto, *, ts: int,
                     group_seq: int = 0,
                     recv: Optional[int] = None) -> UpdateGroup:
    member = make_v5irmsg(150, proto, ts=ts, recv=recv)
    return UpdateGroup(
        template_id=150, symbol="NQM6", exchange="CME",
        members=(member,), group_ts_event_ns=ts, group_seq=group_seq,
    )


def make_snapshot_group(proto: FakeSnapshotProto, *, ts: int,
                        group_seq: int = 0,
                        recv: Optional[int] = None) -> UpdateGroup:
    member = make_v5irmsg(116, proto, ts=ts, recv=recv)
    return UpdateGroup(
        template_id=116, symbol="NQM6", exchange="CME",
        members=(member,), group_ts_event_ns=ts, group_seq=group_seq,
    )


# A tiny BBO ring stub for tests that need to control pre-trade BBO
class FixedBboRing:
    """Test double: every lookup returns the configured BboSnapshot.

    Update is a no-op (test sets fixed before calling).
    """
    def __init__(self, bid_ticks=None, ask_ticks=None,
                 bid_size: int = 0, ask_size: int = 0):
        from v5.translator.rithmic_to_dbn import BboSnapshot
        self._snap = BboSnapshot(
            bid_ticks=bid_ticks, ask_ticks=ask_ticks,
            bid_size=bid_size, ask_size=ask_size, ts_event_ns=0,
        )
        self.update_calls: list = []

    def lookup(self, ts_event_ns: int):
        return self._snap

    def update(self, ts_event_ns, bid_ticks, ask_ticks, bid_size, ask_size):
        self.update_calls.append(
            (ts_event_ns, bid_ticks, ask_ticks, bid_size, ask_size)
        )


class NullBboRing:
    """Lookup returns None — for testing the §16 fallback when BBO absent."""
    def lookup(self, ts_event_ns):
        return None

    def update(self, *a, **k):
        pass
