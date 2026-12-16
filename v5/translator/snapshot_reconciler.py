"""Snapshot reconciliation for tid 116 (ResponseDepthByOrderSnapshot).

Per spec v2.1 §3 Deliverable A + §5 phantom-prevention:

  STRICT:    used on first session OR after explicit operator opt-in.
             Emit 'R' (Clear, F_SNAPSHOT) → per-order 'A' (F_SNAPSHOT)
             from the snapshot; book is replaced wholesale.

  RECONCILE: used on reconnect with a prior book state. Compare snapshot
             vs current book:
               * order in snapshot AND in book, same price+size → no emit
               * order in snapshot AND in book, different size  → 'M'
               * order in snapshot AND in book, different price → 'C'+'A'
               * order in snapshot, NOT in book                 → 'A'
               * order in book, NOT in snapshot                 → 'C'
             All records flagged F_SNAPSHOT. Logged divergence count
             returned in DivergenceReport.

  DEFER:     buffer incremental tid 160 / 150 events received DURING the
             snapshot window (between the 115 request and final 116
             message). Drain buffer in arrival order after snapshot
             complete. Implemented as a simple list — the caller pushes
             deferred V5IRMsg/UpdateGroups onto `pending` and calls
             `drain()` after snapshot.

The reconciler is a stateless function-style module — state lives in
the caller's book + the snapshot data itself. We expose dataclasses to
keep the interface explicit.

Spec references: §3 algorithm, §5 rule "No 'trust snapshot' without
reconciliation. STRICT is opt-in; default on restart is RECONCILE+DEFER."
"""
from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Iterable, Optional

from v5.translator.mbo_msg import (
    MboMsg, F_SNAPSHOT,
)


class SnapshotMode(Enum):
    STRICT = "STRICT"
    RECONCILE = "RECONCILE"
    DEFER = "DEFER"   # Used as a flag alongside one of the above; the
                       # snapshot is processed in STRICT or RECONCILE
                       # AND deferred-events drained afterward.


@dataclass(frozen=True)
class SnapshotOrder:
    """One per-order entry in a tid 116 snapshot."""
    order_id: int
    side: str            # 'B' or 'A'
    price_ticks: int
    size: int


@dataclass
class DivergenceReport:
    """Diff statistics from RECONCILE mode — for telemetry / Tier 2."""
    n_unchanged: int = 0
    n_size_modified: int = 0
    n_price_moved: int = 0
    n_added_to_book: int = 0       # in snapshot, not in book
    n_removed_from_book: int = 0   # in book, not in snapshot

    @property
    def total_diffs(self) -> int:
        return (self.n_size_modified + self.n_price_moved
                + self.n_added_to_book + self.n_removed_from_book)


@dataclass
class SnapshotResult:
    """Output of `reconcile_*`: emitted records + divergence stats."""
    records: list[MboMsg] = field(default_factory=list)
    divergence: DivergenceReport = field(default_factory=DivergenceReport)


def reconcile_strict(
    snapshot_orders: Iterable[SnapshotOrder],
    book,                                # MinimalBook-compatible
    *,
    ts_event_ns: int,
    ts_recv_ns: int,
    intra_seq_start: int,
) -> SnapshotResult:
    """STRICT mode: emit 'R' then per-order 'A', clearing the book.

    The final emitted record gets F_SNAPSHOT but NOT F_LAST — F_LAST is
    set by the Translator at the UpdateGroup boundary. (A snapshot is
    typically delivered across multiple 116 messages; only the final
    one's last record should be F_LAST, and the Translator owns that.)

    Returns SnapshotResult with `divergence` left at defaults (strict
    doesn't track per-order diffs).
    """
    result = SnapshotResult()
    seq = intra_seq_start

    # 1. Reset record
    result.records.append(MboMsg(
        action="R", side="N", order_id=0, price_ticks=0, size=0,
        ts_event_ns=ts_event_ns, ts_recv_ns=ts_recv_ns,
        intra_seq=seq, flags=F_SNAPSHOT,
    ))
    seq += 1
    book.clear()

    # 2. Per-order Adds (in snapshot iteration order — caller decides
    #    priority sort, typically depth_order_priority)
    for o in snapshot_orders:
        result.records.append(MboMsg(
            action="A", side=o.side, order_id=o.order_id,
            price_ticks=o.price_ticks, size=o.size,
            ts_event_ns=ts_event_ns, ts_recv_ns=ts_recv_ns,
            intra_seq=seq, flags=F_SNAPSHOT,
        ))
        book.add(o.order_id, o.side, o.price_ticks, o.size)
        seq += 1

    return result


def reconcile_reconcile(
    snapshot_orders: Iterable[SnapshotOrder],
    book,
    *,
    ts_event_ns: int,
    ts_recv_ns: int,
    intra_seq_start: int,
) -> SnapshotResult:
    """RECONCILE mode: emit only diffs (M/A/C) vs current book."""
    result = SnapshotResult()
    seq = intra_seq_start

    snap_map = {o.order_id: o for o in snapshot_orders}

    # 1. Orders in book but not in snapshot → cancel
    for oid, oside, oprice, osize in list(book.snapshot_orders()):
        if oid not in snap_map:
            result.records.append(MboMsg(
                action="C", side=oside, order_id=oid,
                price_ticks=oprice, size=0,
                ts_event_ns=ts_event_ns, ts_recv_ns=ts_recv_ns,
                intra_seq=seq, flags=F_SNAPSHOT,
            ))
            book.delete(oid)
            seq += 1
            result.divergence.n_removed_from_book += 1

    # 2. Orders in snapshot — add, modify, or no-op
    for oid, o in snap_map.items():
        if not book.has(oid):
            # New
            result.records.append(MboMsg(
                action="A", side=o.side, order_id=oid,
                price_ticks=o.price_ticks, size=o.size,
                ts_event_ns=ts_event_ns, ts_recv_ns=ts_recv_ns,
                intra_seq=seq, flags=F_SNAPSHOT,
            ))
            book.add(oid, o.side, o.price_ticks, o.size)
            seq += 1
            result.divergence.n_added_to_book += 1
            continue

        # In book — compare
        cur_side = book.get_side(oid)
        cur_price = book.get_price_ticks(oid)
        cur_size = book.get_size(oid)
        if cur_price != o.price_ticks:
            # Price moved → emit C at old + A at new (preserve order_id)
            result.records.append(MboMsg(
                action="C", side=cur_side, order_id=oid,
                price_ticks=cur_price, size=0,
                ts_event_ns=ts_event_ns, ts_recv_ns=ts_recv_ns,
                intra_seq=seq, flags=F_SNAPSHOT,
            ))
            seq += 1
            book.delete(oid)
            result.records.append(MboMsg(
                action="A", side=o.side, order_id=oid,
                price_ticks=o.price_ticks, size=o.size,
                ts_event_ns=ts_event_ns, ts_recv_ns=ts_recv_ns,
                intra_seq=seq, flags=F_SNAPSHOT,
            ))
            book.add(oid, o.side, o.price_ticks, o.size)
            seq += 1
            result.divergence.n_price_moved += 1
        elif cur_size != o.size:
            result.records.append(MboMsg(
                action="M", side=o.side, order_id=oid,
                price_ticks=o.price_ticks, size=o.size,
                ts_event_ns=ts_event_ns, ts_recv_ns=ts_recv_ns,
                intra_seq=seq, flags=F_SNAPSHOT,
            ))
            book.modify_size(oid, o.size)
            seq += 1
            result.divergence.n_size_modified += 1
        else:
            result.divergence.n_unchanged += 1

    return result
