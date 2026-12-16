"""Rithmic UpdateGroup → Databento-MBO MboMsg stream translator.

This is the central V5 substrate component. Implements the §3
reconstruction algorithm from spec v2.1, with §16 aggressor handling
and §16.1 6-term Fill/Cancel separation.

Inputs:
    UpdateGroup produced by `v5/sequencer/atomic_batcher.AtomicBatcher`.
    The group is one of:
      - tid 160 (DBO): sealed batch of N per-order events
      - tid 116: snapshot response (one member per 116 message — may
                 itself span multiple UpdateGroups for large books;
                 caller signals snapshot END separately)
      - tid 150: single LastTrade
      - tid 151: single BestBidOffer (forwarded to bbo_ring callback only)
      - tid 156: OrderBook (MBP) — NOT emitted as MboMsg; buffered for
                 Tier-2 monitoring (chunk 5 will implement)
      - tid 119, 152..163 etc: telemetry only

Outputs:
    list[MboMsg] (possibly empty for non-emitting tids). The translator
    sets F_LAST on the LAST emitted record per UpdateGroup if any record
    was emitted, and F_PUBLISHER_SPECIFIC during BLACKOUT.

Pure functional w.r.t. (group, internal-state). All ts arithmetic uses
ints from V5IRMsg.ts_event_ns; no wall-clock.

Spec refs: §3, §5, §14, §16, §16.1; V4-issue cross-ref #14
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Callable, Optional, Protocol

from v5.parser.proto_dispatch import V5IRMsg
from v5.sequencer.atomic_batcher import (
    UpdateGroup, TID_DBO, TID_DBO_END, TID_ORDER_BOOK,
)
from v5.sequencer.intra_seq import intra_seq, INTRA_SEQ_STRIDE
from v5.translator.mbo_msg import (
    MboMsg, with_flag,
    F_LAST, F_SNAPSHOT, F_CLEAR, F_PUBLISHER_SPECIFIC,
)
from v5.translator.trade_correlator import TradeCorrelator, TradeRecord
from v5.translator.snapshot_reconciler import (
    SnapshotMode, SnapshotOrder, SnapshotResult,
    reconcile_strict, reconcile_reconcile,
)
from v5.translator.blackout import BlackoutManager
from v5.translator._minimal_book import MinimalBook


# ---------------------------------------------------------------------------
# Rithmic enum constants (verbatim from depth_by_order_pb2)
# ---------------------------------------------------------------------------
DBO_UPDATE_NEW = 1
DBO_UPDATE_CHANGE = 2
DBO_UPDATE_DELETE = 3

DBO_TXN_BUY = 1
DBO_TXN_SELL = 2

LT_AGGRESSOR_BUY = 1
LT_AGGRESSOR_SELL = 2

# Rithmic 116 ResponseDepthByOrderSnapshot.depth_side is a "B"/"A" string
# (per response_depth_by_order_snapshot_pb2 — verified via DESCRIPTOR fields).
# We accept either string or int (1=BUY, 2=SELL) defensively.


# ---------------------------------------------------------------------------
# Book / BBO interfaces — Protocols so chunk-3 can plug in the real L3 book
# ---------------------------------------------------------------------------
class BookInterface(Protocol):
    def get_side(self, order_id: int) -> str: ...        # 'B','A','N'
    def get_size(self, order_id: int) -> int: ...
    def get_price_ticks(self, order_id: int) -> int: ...
    def has(self, order_id: int) -> bool: ...
    def is_empty(self) -> bool: ...
    def add(self, order_id: int, side: str, price_ticks: int, size: int) -> None: ...
    def modify_size(self, order_id: int, size: int) -> None: ...
    def modify_price(self, order_id: int, price_ticks: int) -> None: ...
    def delete(self, order_id: int) -> None: ...
    def clear(self) -> None: ...
    def would_cross(self, side: str, price_ticks: int) -> bool: ...
    def best_bid_ticks(self) -> Optional[int]: ...
    def best_ask_ticks(self) -> Optional[int]: ...
    def snapshot_orders(self) -> list[tuple[int, str, int, int]]: ...


# Unified BboSnapshot (chunk 6a tech-debt cleanup). The chunk-3
# `v5/book/bbo_ring.BboSnapshot` is the single canonical definition; this
# module re-exports it under the same name for backwards compatibility.
# Field name is `ts_event_ns` (semantically clearer than the old `ts_ns`).
from v5.book.bbo_ring import BboSnapshot  # noqa: E402


class BboRingInterface(Protocol):
    """Protocol for the BBO ring. Field-name unified with chunk-3
    `v5/book/bbo_ring.BboRing` — both lookup and update use `ts_event_ns`.
    """
    def lookup(self, ts_event_ns: int) -> Optional[BboSnapshot]: ...
    def update(self, ts_event_ns: int, bid_ticks: Optional[int],
               ask_ticks: Optional[int], bid_size: int, ask_size: int) -> None: ...


# ---------------------------------------------------------------------------
# Helper conversions
# ---------------------------------------------------------------------------
def _price_to_ticks(price: float, tick_size: float) -> int:
    """Convert float price → integer ticks via round(price/tick_size).

    Round-to-nearest is safer than int() truncation against the tiny
    1e-14-style FP noise Rithmic sometimes carries on doubles. Spec §14:
    "Prices stored as int64 ticks." Conversion happens ONCE at this
    boundary; everything downstream is integer.
    """
    return int(round(float(price) / float(tick_size)))


def _order_id_to_int(raw_oid) -> int:
    """160 / 116 carry exchange_order_id as `string`. We hash to int64.

    Python int handles arbitrary precision, but DBN MBO order_id is
    uint64. For test determinism + 64-bit safety we use a fast stable
    hash that fits in uint64.
    """
    if isinstance(raw_oid, int):
        return int(raw_oid) & ((1 << 64) - 1)
    if raw_oid is None:
        return 0
    s = str(raw_oid)
    if not s:
        return 0
    # Try direct parse first — most Rithmic exchange_order_ids are
    # numeric strings. Falls back to FNV-1a 64-bit for non-numeric.
    try:
        return int(s) & ((1 << 64) - 1)
    except ValueError:
        h = 0xcbf29ce484222325
        for b in s.encode("utf-8"):
            h ^= b
            h = (h * 0x100000001b3) & ((1 << 64) - 1)
        return h


def _dbo_side_from_txn(txn_type: int) -> str:
    """160.TransactionType (BUY=1, SELL=2) → MboMsg side ('B'/'A')."""
    if txn_type == DBO_TXN_BUY:
        return "B"
    if txn_type == DBO_TXN_SELL:
        return "A"
    return "N"


def _aggressor_sign(
    raw_aggressor: int,
    trade_price_ticks: int,
    pre_trade_bbo: Optional[BboSnapshot],
) -> Optional[int]:
    """Determine trade aggressor side per spec §16.

    Returns:
      +1: BUY aggressor
      -1: SELL aggressor
       0: ambiguous (inside spread, no aggressor info)
      None: unknown (no aggressor field AND no pre-trade BBO) — drop trade
            from OFI accumulation; MboMsg emitted with side='N'.

    Priority:
      1. Use raw_aggressor field if non-zero (BUY=1, SELL=2).
      2. Else infer from pre_trade_bbo:
           price_ticks >= ask_ticks → +1 (BUY crossed ask)
           price_ticks <= bid_ticks → -1 (SELL crossed bid)
           strictly inside spread   →  0 (ambiguous)
      3. No BBO → None.
    """
    if raw_aggressor == LT_AGGRESSOR_BUY:
        return +1
    if raw_aggressor == LT_AGGRESSOR_SELL:
        return -1
    # Inference path
    if pre_trade_bbo is None:
        return None
    bid = pre_trade_bbo.bid_ticks
    ask = pre_trade_bbo.ask_ticks
    if bid is None or ask is None:
        return None
    if trade_price_ticks >= ask:
        return +1
    if trade_price_ticks <= bid:
        return -1
    return 0  # inside spread — ambiguous


# ---------------------------------------------------------------------------
# Telemetry record (emitted out-of-band, not in MboMsg stream)
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class TranslatorTelemetry:
    """Out-of-band event for daemon logging. Not part of MboMsg stream."""
    kind: str          # 'BLACKOUT_ENTER' | 'BLACKOUT_EXIT'
                       # | 'SNAPSHOT_REQUEST' | 'PRICE_CHANGE_UNKNOWN_ORDER'
                       # | 'DELETE_UNKNOWN_ORDER' | 'AMBIGUOUS_AGGRESSOR'
                       # | 'AGGRESSOR_UNKNOWN_DROPPED'
                       # | 'MBP_BUFFERED' | 'CROSS_DETECTED'
    ts_ns: int
    detail: str = ""


# ---------------------------------------------------------------------------
# Translator
# ---------------------------------------------------------------------------
class Translator:
    """Stateful translator. One instance per (symbol, exchange)."""

    def __init__(
        self,
        tick_size: float,
        *,
        book: Optional[BookInterface] = None,
        trade_correlator: Optional[TradeCorrelator] = None,
        bbo_ring: Optional[BboRingInterface] = None,
        snapshot_mode: SnapshotMode = SnapshotMode.RECONCILE,
        snapshot_request_callback: Optional[Callable[[int], None]] = None,
        bbo_callback: Optional[Callable[[V5IRMsg], None]] = None,
        telemetry_callback: Optional[Callable[[TranslatorTelemetry], None]] = None,
    ):
        if tick_size <= 0:
            raise ValueError(f"tick_size must be > 0, got {tick_size}")
        self._tick_size: float = float(tick_size)
        self.book: BookInterface = book if book is not None else MinimalBook()
        self.trade_correlator: TradeCorrelator = (
            trade_correlator if trade_correlator is not None else TradeCorrelator()
        )
        self._bbo_ring: Optional[BboRingInterface] = bbo_ring
        self.snapshot_mode: SnapshotMode = snapshot_mode
        self._snapshot_request_cb = snapshot_request_callback
        self._bbo_cb = bbo_callback
        self._telemetry_cb = telemetry_callback

        # Snapshot DEFER queue — UpdateGroups received during a 116
        # window are buffered here and drained when caller flips
        # `snapshot_in_progress = False`.
        self.snapshot_in_progress: bool = False
        self._defer_queue: list[UpdateGroup] = []

        # Blackout
        self.blackout: BlackoutManager = BlackoutManager()

        # MBP buffer (tid 156 → chunk 5 Tier-2 monitor)
        self.mbp_buffer: list[UpdateGroup] = []

        # Telemetry collected during translate() call (in addition to
        # callback). Cleared at start of each translate() — exposed for
        # tests to assert on.
        self.last_telemetry: list[TranslatorTelemetry] = []

    # ----- helpers -----
    def _telemetry(self, kind: str, ts_ns: int, detail: str = "") -> None:
        t = TranslatorTelemetry(kind=kind, ts_ns=ts_ns, detail=detail)
        self.last_telemetry.append(t)
        if self._telemetry_cb is not None:
            self._telemetry_cb(t)

    def _maybe_flag_blackout(self, msg: MboMsg) -> MboMsg:
        """If we're in blackout, OR F_PUBLISHER_SPECIFIC into the msg."""
        if self.blackout.active:
            return with_flag(msg, F_PUBLISHER_SPECIFIC)
        return msg

    def _bbo_at(self, ts_ns: int) -> Optional[BboSnapshot]:
        """Lookup pre-trade BBO via bbo_ring callback or derive from
        internal book.

        Spec §16 v2.1.1: prefer 160-reconstructed book; tid 151 is
        cross-check only. If the caller didn't inject a bbo_ring we
        fall back to the book's own best_bid/best_ask (no time-ring).
        """
        if self._bbo_ring is not None:
            return self._bbo_ring.lookup(ts_ns)
        bb = self.book.best_bid_ticks()
        ba = self.book.best_ask_ticks()
        if bb is None and ba is None:
            return None
        return BboSnapshot(
            bid_ticks=bb,
            ask_ticks=ba,
            bid_size=0,
            ask_size=0,
            ts_event_ns=ts_ns,
        )

    # ----- main entry point -----
    def translate(self, group: UpdateGroup) -> list[MboMsg]:
        """Convert one sealed UpdateGroup → list of MboMsg.

        DEFER semantics: while `snapshot_in_progress`, incoming 160/150/151
        groups are queued and an empty list returned. Caller drains via
        `drain_deferred()` after snapshot END.
        """
        self.last_telemetry = []  # reset per-call telemetry buffer

        # DEFER queue: spec §3 — buffer 160 events received during
        # snapshot window. (116 messages themselves are NOT deferred.)
        if (self.snapshot_in_progress and
                group.template_id in (TID_DBO, 150, 151, TID_ORDER_BOOK)):
            self._defer_queue.append(group)
            return []

        tid = group.template_id
        if tid == TID_DBO:
            return self._handle_dbo(group)
        if tid == 116:
            return self._handle_snapshot(group)
        if tid == 150:
            return self._handle_trade(group)
        if tid == 151:
            self._handle_bbo(group)
            return []
        if tid == TID_ORDER_BOOK:
            # MBP — buffer for Tier-2 monitor (chunk 5)
            self.mbp_buffer.append(group)
            self._telemetry("MBP_BUFFERED", group.group_ts_event_ns,
                            f"n_members={len(group.members)}")
            return []
        if tid == TID_DBO_END:
            # Should never happen — 161 is consumed by AtomicBatcher.
            # But if it leaks through (warning group: DBO_END_NO_BUFFER),
            # treat as no-op + telemetry.
            self._telemetry("UNEXPECTED_DBO_END", group.group_ts_event_ns)
            return []
        # 119 / 121 / 152..163 / unknown — informational only
        return []

    def drain_deferred(self) -> list[MboMsg]:
        """Apply any UpdateGroups buffered during snapshot window.

        Caller invokes after `snapshot_in_progress = False`. Returns the
        concatenated MboMsg output of replaying all deferred groups in
        arrival order.
        """
        out: list[MboMsg] = []
        deferred = self._defer_queue
        self._defer_queue = []
        # Important: we re-enter translate() with snapshot_in_progress=False
        # so the events actually process.
        for g in deferred:
            out.extend(self.translate(g))
        return out

    # ----- tid 160: DepthByOrder batch -----
    def _handle_dbo(self, group: UpdateGroup) -> list[MboMsg]:
        records: list[MboMsg] = []

        # Each UpdateGroup member is a tid 160 V5IRMsg. The proto carries
        # parallel repeated fields indexed by position. We flatten across
        # all members in member-then-position order, assigning intra_seq
        # via parent_seq*STRIDE + element_index (spec §5/§14).
        element_index = 0
        for member in group.members:
            raw = member.raw
            n = len(raw.update_type)
            for i in range(n):
                ut = int(raw.update_type[i])
                txn = int(raw.transaction_type[i])
                price = float(raw.depth_price[i])
                size = int(raw.depth_size[i])
                prev_price = float(raw.prev_depth_price[i])
                prev_price_flag = bool(raw.prev_depth_price_flag[i])
                oid = _order_id_to_int(raw.exchange_order_id[i])

                price_ticks = _price_to_ticks(price, self._tick_size)
                side = _dbo_side_from_txn(txn)
                ts_ev = member.ts_event_ns
                ts_rv = member.ts_recv_ns

                if ut == DBO_UPDATE_NEW:
                    seq = intra_seq(group.group_seq, element_index)
                    element_index += 1
                    # Cross check (spec §3.5) — never evict, mark blackout
                    if self.book.would_cross(side, price_ticks):
                        self.blackout.enter(ts_ev)
                        self._telemetry("CROSS_DETECTED", ts_ev,
                                        f"side={side} price_ticks={price_ticks}")
                        # Still emit the record (downstream features will
                        # NaN via F_PUBLISHER_SPECIFIC) AND still add to
                        # book so the cancel/fill that resolves the cross
                        # is processable. Spec §5: "Bids are never
                        # preemptively evicted."
                    msg = MboMsg(
                        action="A", side=side, order_id=oid,
                        price_ticks=price_ticks, size=size,
                        ts_event_ns=ts_ev, ts_recv_ns=ts_rv,
                        intra_seq=seq, flags=0,
                    )
                    records.append(self._maybe_flag_blackout(msg))
                    # Add to book — KeyError on dup means upstream sent
                    # duplicate order_id; surface it (spec §4 invariant).
                    if not self.book.has(oid):
                        self.book.add(oid, side, price_ticks, size)
                    # else: silent retain — could happen on snapshot race;
                    # the snapshot reconciler is responsible for clearing.

                elif ut == DBO_UPDATE_DELETE:
                    seq = intra_seq(group.group_seq, element_index)
                    element_index += 1
                    # Resting side: ideally from book lookup. Falls back
                    # to txn-derived side if book doesn't know (shouldn't
                    # happen normally but defensive).
                    book_side = self.book.get_side(oid)
                    resting_side = book_side if book_side != "N" else side
                    book_size = self.book.get_size(oid)
                    if book_size <= 0:
                        # Unknown order — emit Cancel anyway w/ size=0
                        self._telemetry("DELETE_UNKNOWN_ORDER", ts_ev,
                                        f"oid={oid}")
                        msg = MboMsg(
                            action="C", side=resting_side, order_id=oid,
                            price_ticks=price_ticks, size=0,
                            ts_event_ns=ts_ev, ts_recv_ns=ts_rv,
                            intra_seq=seq, flags=0,
                        )
                        records.append(self._maybe_flag_blackout(msg))
                        continue
                    # §16.1 fill-correlation
                    trade = self.trade_correlator.lookup(
                        ts_ns=ts_ev, price_ticks=price_ticks,
                        resting_side=resting_side,
                    )
                    if trade is not None:
                        fill_size = min(book_size, trade.remaining)
                        msg = MboMsg(
                            action="F", side=resting_side, order_id=oid,
                            price_ticks=price_ticks, size=fill_size,
                            ts_event_ns=ts_ev, ts_recv_ns=ts_rv,
                            intra_seq=seq, flags=0,
                        )
                        records.append(self._maybe_flag_blackout(msg))
                        self.trade_correlator.consume(trade, fill_size)
                    else:
                        msg = MboMsg(
                            action="C", side=resting_side, order_id=oid,
                            price_ticks=price_ticks, size=0,
                            ts_event_ns=ts_ev, ts_recv_ns=ts_rv,
                            intra_seq=seq, flags=0,
                        )
                        records.append(self._maybe_flag_blackout(msg))
                    self.book.delete(oid)

                elif ut == DBO_UPDATE_CHANGE:
                    if prev_price_flag:
                        # Price change: emit C at prev_depth_price then
                        # A at depth_price, preserving order_id.
                        prev_ticks = _price_to_ticks(prev_price,
                                                     self._tick_size)
                        book_side = self.book.get_side(oid)
                        eff_side = book_side if book_side != "N" else side

                        # Emit C at prev_price first (no blackout state yet
                        # — the new price hasn't been checked).
                        seq_c = intra_seq(group.group_seq, element_index)
                        element_index += 1
                        c_msg = MboMsg(
                            action="C", side=eff_side, order_id=oid,
                            price_ticks=prev_ticks, size=0,
                            ts_event_ns=ts_ev, ts_recv_ns=ts_rv,
                            intra_seq=seq_c, flags=0,
                        )
                        records.append(self._maybe_flag_blackout(c_msg))

                        # Delete the old order from book BEFORE the cross
                        # check, so the check runs against the post-delete
                        # state.
                        if self.book.has(oid):
                            self.book.delete(oid)

                        # v2.2.2 FIX: cross check on the new (eff_side,
                        # price_ticks). Mirrors NEW branch at line 382.
                        # Bug pre-fix: this branch added at the new price
                        # without checking would_cross, causing silent
                        # crossed-book states that bbo_ring snapshotted
                        # into FeatureFrames (38% of bars crossed on
                        # 5-14 RTH per phase 2 diagnostic).
                        if self.book.would_cross(eff_side, price_ticks):
                            self.blackout.enter(ts_ev)
                            self._telemetry(
                                "CROSS_DETECTED", ts_ev,
                                f"side={eff_side} price_ticks={price_ticks} "
                                f"src=CHANGE_with_prev_price_flag oid={oid}",
                            )

                        # Emit A at new price (now with blackout flag if
                        # we just entered blackout above).
                        seq_a = intra_seq(group.group_seq, element_index)
                        element_index += 1
                        a_msg = MboMsg(
                            action="A", side=eff_side, order_id=oid,
                            price_ticks=price_ticks, size=size,
                            ts_event_ns=ts_ev, ts_recv_ns=ts_rv,
                            intra_seq=seq_a, flags=0,
                        )
                        records.append(self._maybe_flag_blackout(a_msg))

                        # Re-add at new price+side+size. Spec §5: never
                        # preemptively evict; blackout-tagged downstream
                        # consumers handle the crossed state.
                        try:
                            self.book.add(oid, eff_side, price_ticks, size)
                        except KeyError:
                            pass
                    else:
                        # Size-only modify (or partial fill if size decreased
                        # AND a recent matching Trade is in the ring).
                        book_side = self.book.get_side(oid)
                        eff_side = book_side if book_side != "N" else side
                        prior_size = self.book.get_size(oid)
                        size_delta = prior_size - size  # >0 = decreased
                        seq = intra_seq(group.group_seq, element_index)
                        element_index += 1

                        if prior_size <= 0:
                            # Unknown order — treat as Modify directly
                            self._telemetry("MODIFY_UNKNOWN_ORDER", ts_ev,
                                            f"oid={oid}")
                            msg = MboMsg(
                                action="M", side=eff_side, order_id=oid,
                                price_ticks=price_ticks, size=size,
                                ts_event_ns=ts_ev, ts_recv_ns=ts_rv,
                                intra_seq=seq, flags=0,
                            )
                            records.append(self._maybe_flag_blackout(msg))
                            # don't update book — order unknown
                            continue

                        if size_delta > 0:
                            trade = self.trade_correlator.lookup(
                                ts_ns=ts_ev, price_ticks=price_ticks,
                                resting_side=eff_side,
                            )
                            if trade is not None:
                                fill_size = min(size_delta, trade.remaining)
                                msg = MboMsg(
                                    action="F", side=eff_side, order_id=oid,
                                    price_ticks=price_ticks, size=fill_size,
                                    ts_event_ns=ts_ev, ts_recv_ns=ts_rv,
                                    intra_seq=seq, flags=0,
                                )
                                records.append(self._maybe_flag_blackout(msg))
                                self.trade_correlator.consume(trade, fill_size)
                                self.book.modify_size(oid, size)
                                continue
                        # Plain Modify (size-only)
                        msg = MboMsg(
                            action="M", side=eff_side, order_id=oid,
                            price_ticks=price_ticks, size=size,
                            ts_event_ns=ts_ev, ts_recv_ns=ts_rv,
                            intra_seq=seq, flags=0,
                        )
                        records.append(self._maybe_flag_blackout(msg))
                        self.book.modify_size(oid, size)

                else:
                    # Unknown update_type — log telemetry, skip
                    self._telemetry("UNKNOWN_DBO_UPDATE_TYPE",
                                    ts_ev, f"ut={ut}")

        # End-of-group housekeeping
        # 1. Set F_LAST on the final emitted record (spec §3, 161 boundary)
        if records:
            records[-1] = with_flag(records[-1], F_LAST)
        # 2. Evict stale trades from correlator using the group ts
        self.trade_correlator.evict_older_than(group.group_ts_event_ns)
        # 3. Check blackout recovery; fire snapshot-request if persistent
        if self.blackout.check_recovery(group.group_ts_event_ns, self.book):
            self._telemetry("BLACKOUT_EXIT", group.group_ts_event_ns)
        if self.blackout.should_request_snapshot(group.group_ts_event_ns):
            self._telemetry("SNAPSHOT_REQUEST", group.group_ts_event_ns,
                            "blackout > 5ms")
            if self._snapshot_request_cb is not None:
                self._snapshot_request_cb(group.group_ts_event_ns)

        return records

    # ----- tid 116: snapshot -----
    def _handle_snapshot(self, group: UpdateGroup) -> list[MboMsg]:
        records: list[MboMsg] = []
        # Each 116 member carries `repeated` arrays of order entries.
        # Flatten across members; build SnapshotOrder list.
        snap_orders: list[SnapshotOrder] = []
        ts_ev = group.group_ts_event_ns
        ts_rv = group.members[-1].ts_recv_ns if group.members else ts_ev

        for member in group.members:
            raw = member.raw
            n = len(raw.depth_price)
            for i in range(n):
                price = float(raw.depth_price[i])
                size = int(raw.depth_size[i])
                # depth_side is a `string` ("B"/"A") in the proto.
                # Tolerate int form (1=BUY → "B", 2=SELL → "A").
                ds_raw = raw.depth_side[i] if hasattr(raw, "depth_side") else None
                if isinstance(ds_raw, str):
                    side = "B" if ds_raw.upper().startswith("B") else "A"
                elif isinstance(ds_raw, int):
                    side = "B" if ds_raw == DBO_TXN_BUY else "A"
                else:
                    side = "N"
                oid_raw = raw.exchange_order_id[i]
                oid = _order_id_to_int(oid_raw)
                snap_orders.append(SnapshotOrder(
                    order_id=oid, side=side, price_ticks=_price_to_ticks(
                        price, self._tick_size), size=size,
                ))

        intra_start = intra_seq(group.group_seq, 0)
        if self.snapshot_mode == SnapshotMode.STRICT or self.book.is_empty():
            result = reconcile_strict(
                snap_orders, self.book,
                ts_event_ns=ts_ev, ts_recv_ns=ts_rv,
                intra_seq_start=intra_start,
            )
        else:
            result = reconcile_reconcile(
                snap_orders, self.book,
                ts_event_ns=ts_ev, ts_recv_ns=ts_rv,
                intra_seq_start=intra_start,
            )
        records.extend(result.records)

        if records:
            records[-1] = with_flag(records[-1], F_LAST)
        return records

    # ----- tid 150: LastTrade -----
    def _handle_trade(self, group: UpdateGroup) -> list[MboMsg]:
        records: list[MboMsg] = []
        # 150 always emits as a 1-element group (spec — no batching)
        for idx, member in enumerate(group.members):
            raw = member.raw
            # Ignore session-replay ticks (spec Deliverable A §150)
            if bool(getattr(raw, "is_snapshot", False)):
                continue
            price = float(raw.trade_price)
            size = int(raw.trade_size)
            agg = int(getattr(raw, "aggressor", 0) or 0)
            price_ticks = _price_to_ticks(price, self._tick_size)
            ts_ev = member.ts_event_ns
            ts_rv = member.ts_recv_ns

            # Pre-trade BBO at ts - 1µs (spec §16)
            pre_bbo = self._bbo_at(ts_ev - 1_000)
            sign = _aggressor_sign(agg, price_ticks, pre_bbo)

            if sign is None:
                # No aggressor info + no BBO — drop from OFI; emit T
                # with side='N' so downstream sees the print but doesn't
                # accumulate into OFI.
                self._telemetry("AGGRESSOR_UNKNOWN_DROPPED", ts_ev,
                                f"price={price} size={size}")
                aggressor_side = "N"
                resting_side = "N"
            elif sign == 0:
                self._telemetry("AMBIGUOUS_AGGRESSOR", ts_ev,
                                f"price={price} bid={pre_bbo.bid_ticks if pre_bbo else None}"
                                f" ask={pre_bbo.ask_ticks if pre_bbo else None}")
                aggressor_side = "N"
                resting_side = "N"
            else:
                aggressor_side = "B" if sign > 0 else "A"
                resting_side = "A" if sign > 0 else "B"

            seq = intra_seq(group.group_seq, idx)
            t_msg = MboMsg(
                action="T", side=aggressor_side,
                order_id=_order_id_to_int(
                    getattr(raw, "aggressor_exchange_order_id", 0)),
                price_ticks=price_ticks, size=size,
                ts_event_ns=ts_ev, ts_recv_ns=ts_rv,
                intra_seq=seq, flags=0,
            )
            records.append(self._maybe_flag_blackout(t_msg))

            # Register with correlator if we have a determinate side.
            # When sign==0 or None, do NOT register — there's no resting
            # side to match against, and the §16.1 OFI gate explicitly
            # excludes these from accumulation.
            if resting_side in ("B", "A"):
                self.trade_correlator.register(TradeRecord(
                    ts_ns=ts_ev,
                    price_ticks=price_ticks,
                    aggressor_side=aggressor_side,
                    resting_side=resting_side,
                    size=size,
                    resting_order_id=_order_id_to_int(
                        getattr(raw, "exchange_order_id", 0)),
                ))

        if records:
            records[-1] = with_flag(records[-1], F_LAST)
        return records

    # ----- tid 151: BBO forward to ring -----
    def _handle_bbo(self, group: UpdateGroup) -> None:
        if self._bbo_cb is not None:
            for m in group.members:
                self._bbo_cb(m)
        # Also try to populate internal bbo_ring if supplied
        if self._bbo_ring is not None:
            for m in group.members:
                raw = m.raw
                bid_p = getattr(raw, "bid_price", None)
                ask_p = getattr(raw, "ask_price", None)
                bid_ticks = (_price_to_ticks(bid_p, self._tick_size)
                             if bid_p else None)
                ask_ticks = (_price_to_ticks(ask_p, self._tick_size)
                             if ask_p else None)
                bid_sz = int(getattr(raw, "bid_size", 0) or 0)
                ask_sz = int(getattr(raw, "ask_size", 0) or 0)
                self._bbo_ring.update(
                    ts_event_ns=m.ts_event_ns,
                    bid_ticks=bid_ticks, ask_ticks=ask_ticks,
                    bid_size=bid_sz, ask_size=ask_sz,
                )
