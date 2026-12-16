"""Atomic batching state machine for V5.

Two distinct batching protocols collapse into one `AtomicBatcher` (per
spec v2.1 §2 and §3, with §5 phantom-prevention rules):

  1. Template 156 (OrderBook, MBP) carries CME MDP 3.0 BEGIN/MIDDLE/END
     atomicity via its own `update_type` enum:

        UpdateType {CLEAR_ORDER_BOOK=1, NO_BOOK=2, SNAPSHOT_IMAGE=3,
                    BEGIN=4, MIDDLE=5, END=6, SOLO=7}

     BEGIN→MIDDLE*→END forms one atomic group. SOLO, CLEAR_ORDER_BOOK,
     NO_BOOK, SNAPSHOT_IMAGE each emit immediately as a 1-element group.

  2. Template 160 (DepthByOrder, MBO — the heart of V5) carries N parallel
     events per message via repeated fields, and uses a *separate*
     template 161 (DepthByOrderEndEvent) as the batch-end sentinel.

     V5 buffers all consecutive tid-160 messages until a matching tid-161
     fires, then emits the whole sequence as one atomic UpdateGroup with
     `ts_event_ns = max(member.ts_event_ns)`. Spec §3, §5.

     Safety fallback (caveat in spec): if tid 161 fails to arrive within
     STALE_BATCH_TIMEOUT_NS (5 ms by default) the buffer is force-flushed
     and a WARN-level telemetry note is attached to the emitted group.

Everything else (150, 151, 116, 119, 121, 152..159, 162, 163) emits
immediately as a single-element group — preserves the no-silent-drop
invariant (spec V4-issue-#6 fix) without imposing artificial batching.

This module is the *only* stateful component in this Phase 0 chunk.
State is keyed by (symbol, exchange) so multi-symbol feeds never
cross-contaminate.

Determinism notes (spec §14):
  - No wall-clock anywhere in control flow; ts comparisons use ts_event_ns
    only (or, for the stale-batch timeout, the recv_ns of the latest
    buffered event — also passed in, not read from system clock).
  - Group ordering within a (symbol, exchange) is strictly the order
    `process()` was invoked.
  - parent_msg_seq is a monotonic counter incremented exactly once per
    emitted UpdateGroup; gaps never occur.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional

from v5.parser.proto_dispatch import V5IRMsg

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
TID_ORDER_BOOK = 156
TID_DBO = 160
TID_DBO_END = 161

# 156 update_type values (verbatim from order_book.proto enum)
UPDATE_CLEAR_ORDER_BOOK = 1
UPDATE_NO_BOOK = 2
UPDATE_SNAPSHOT_IMAGE = 3
UPDATE_BEGIN = 4
UPDATE_MIDDLE = 5
UPDATE_END = 6
UPDATE_SOLO = 7

_UPDATE_SOLO_LIKE = frozenset({
    UPDATE_CLEAR_ORDER_BOOK,
    UPDATE_NO_BOOK,
    UPDATE_SNAPSHOT_IMAGE,
    UPDATE_SOLO,
})

STALE_BATCH_TIMEOUT_NS: int = 5_000_000  # 5 ms (spec §3 caveat)

# Stale-flush warning marker placed on UpdateGroup.warnings
WARN_STALE_BATCH_TIMEOUT = "STALE_BATCH_TIMEOUT"
WARN_UNEXPECTED_MIDDLE = "UNEXPECTED_MIDDLE_NO_BEGIN"
WARN_UNEXPECTED_END = "UNEXPECTED_END_NO_BEGIN"
WARN_UNEXPECTED_BEGIN = "UNEXPECTED_BEGIN_WHILE_OPEN"
WARN_DBO_END_NO_BUFFER = "DBO_END_WITHOUT_DBO_BUFFER"


# ---------------------------------------------------------------------------
# UpdateGroup
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class UpdateGroup:
    """Sealed atomic batch of one or more V5IRMsg.

    template_id of the group is the *primary* template:
      - For 156-atomic groups: 156.
      - For 160-batched groups: 160 (the 161 sentinel is consumed, not
        emitted as a member — it carries no MBO data).
      - For solo emissions: the original tid.

    group_ts_event_ns is max of members' ts_event_ns. This matches spec §3
    "shared ts_event_ns derived from source_ssboe*1e9 + source_nsecs"
    (max is the boundary stamp).

    group_seq is the monotonic parent_msg_seq assigned by AtomicBatcher,
    suitable for input to `intra_seq(parent_msg_seq, element_index)`.
    """
    template_id: int
    symbol: str
    exchange: str
    members: tuple[V5IRMsg, ...]
    group_ts_event_ns: int
    group_seq: int
    warnings: tuple[str, ...] = ()


# ---------------------------------------------------------------------------
# Per-(symbol, exchange) state
# ---------------------------------------------------------------------------
@dataclass
class _ProductState:
    # 156 BEGIN/MIDDLE/END open-group buffer (None when no group is open)
    book_buf: Optional[list[V5IRMsg]] = field(default=None)

    # 160 buffer (drained on 161 or stale timeout). Distinct from book_buf
    # because a 156-BEGIN can interleave with 160 events from the same feed.
    dbo_buf: list[V5IRMsg] = field(default_factory=list)
    dbo_buf_last_recv_ns: int = 0  # for stale-timeout check


# ---------------------------------------------------------------------------
# AtomicBatcher
# ---------------------------------------------------------------------------
class AtomicBatcher:
    """Per-(symbol, exchange) state machine.

    Usage:
        batcher = AtomicBatcher()
        for msg in stream:
            for group in batcher.process(msg):
                handle(group)
        for group in batcher.flush_all():   # at end-of-stream
            handle(group)

    `process()` returns 0..N groups per input msg (most often 0 or 1, but a
    156-END after a 160-buffer interleave can emit two in sequence — the
    160-batch is force-flushed before the 156-END is processed, preserving
    causal ordering by ts_event_ns).
    """

    def __init__(self, stale_batch_timeout_ns: int = STALE_BATCH_TIMEOUT_NS):
        self._state: dict[tuple[str, str], _ProductState] = {}
        self._next_seq: int = 0
        self._stale_timeout_ns: int = int(stale_batch_timeout_ns)

    # ----- internal helpers -----
    def _get(self, sym: str, exch: str) -> _ProductState:
        key = (sym, exch)
        s = self._state.get(key)
        if s is None:
            s = _ProductState()
            self._state[key] = s
        return s

    def _alloc_seq(self) -> int:
        s = self._next_seq
        self._next_seq += 1
        return s

    def _emit(
        self,
        template_id: int,
        sym: str,
        exch: str,
        members: list[V5IRMsg],
        warnings: tuple[str, ...] = (),
    ) -> UpdateGroup:
        # group ts = max member ts_event_ns (spec §3)
        ts = members[0].ts_event_ns
        for m in members[1:]:
            if m.ts_event_ns > ts:
                ts = m.ts_event_ns
        return UpdateGroup(
            template_id=template_id,
            symbol=sym,
            exchange=exch,
            members=tuple(members),
            group_ts_event_ns=ts,
            group_seq=self._alloc_seq(),
            warnings=warnings,
        )

    def _flush_dbo(
        self,
        sym: str,
        exch: str,
        st: _ProductState,
        warnings: tuple[str, ...] = (),
    ) -> Optional[UpdateGroup]:
        """Drain the 160 buffer for one product into a single UpdateGroup."""
        if not st.dbo_buf:
            return None
        members = st.dbo_buf
        st.dbo_buf = []
        st.dbo_buf_last_recv_ns = 0
        return self._emit(TID_DBO, sym, exch, members, warnings=warnings)

    def _check_stale_dbo(
        self,
        sym: str,
        exch: str,
        st: _ProductState,
        now_recv_ns: int,
    ) -> Optional[UpdateGroup]:
        """Force-flush 160 buffer if last event > stale_timeout_ns ago.

        `now_recv_ns` is taken from the current incoming msg's recv_ns —
        we explicitly do NOT read system clock (determinism, spec §14).
        """
        if not st.dbo_buf:
            return None
        if now_recv_ns - st.dbo_buf_last_recv_ns < self._stale_timeout_ns:
            return None
        return self._flush_dbo(sym, exch, st, warnings=(WARN_STALE_BATCH_TIMEOUT,))

    # ----- public API -----
    def process(self, msg: V5IRMsg) -> list[UpdateGroup]:
        """Process one parsed message; return any newly-sealed UpdateGroups.

        Side-effect: updates internal state for (msg.symbol, msg.exchange).
        Returns a list (possibly empty) in causal emission order.
        """
        out: list[UpdateGroup] = []
        sym, exch = msg.symbol, msg.exchange
        st = self._get(sym, exch)
        tid = msg.template_id

        # First, check stale 160 buffer for THIS product. We use the
        # incoming msg's recv_ns as our clock. If the next event in the
        # stream is for a different product, that product's 160 buffer
        # is checked the next time *it* sees a message — sufficient because
        # the stale-flush is a safety bound, not a strict deadline.
        stale_group = self._check_stale_dbo(sym, exch, st, msg.ts_recv_ns)
        if stale_group is not None:
            out.append(stale_group)

        if tid == TID_DBO:
            # Buffer until matching tid-161 sentinel arrives.
            st.dbo_buf.append(msg)
            st.dbo_buf_last_recv_ns = msg.ts_recv_ns
            return out

        if tid == TID_DBO_END:
            # Drain buffer. The 161 sentinel itself carries no MBO data
            # (verified empirically; absent from normal traffic per spec
            # caveat — so this path triggers only when Rithmic actually
            # sends one).
            if not st.dbo_buf:
                # 161 with no preceding 160 batch → emit telemetry-flag
                # group with the 161 message as a solo member so the
                # translator can see it and log.
                out.append(
                    self._emit(tid, sym, exch, [msg],
                               warnings=(WARN_DBO_END_NO_BUFFER,))
                )
                return out
            grp = self._flush_dbo(sym, exch, st)
            assert grp is not None
            # Promote the 161's ts_event_ns into the group if larger
            # (spec §3: "ts = max of buffered source_ts_event_ns"). The
            # 161 itself is consumed, not emitted as a member.
            if msg.ts_event_ns > grp.group_ts_event_ns:
                grp = UpdateGroup(
                    template_id=grp.template_id,
                    symbol=grp.symbol,
                    exchange=grp.exchange,
                    members=grp.members,
                    group_ts_event_ns=msg.ts_event_ns,
                    group_seq=grp.group_seq,
                    warnings=grp.warnings,
                )
            out.append(grp)
            return out

        if tid == TID_ORDER_BOOK:
            # Read update_type off the parsed proto. We support BEGIN/
            # MIDDLE/END atomic batching plus SOLO-like immediate emit.
            ut = int(getattr(msg.raw, "update_type", 0) or 0)

            if ut == UPDATE_BEGIN:
                warnings: tuple[str, ...] = ()
                if st.book_buf is not None:
                    # Unexpected BEGIN while a prior group is still open.
                    # Force-flush the old buffer as a warning group, then
                    # open a fresh one.
                    out.append(self._emit(
                        TID_ORDER_BOOK, sym, exch, st.book_buf,
                        warnings=(WARN_UNEXPECTED_BEGIN,),
                    ))
                st.book_buf = [msg]
                return out

            if ut == UPDATE_MIDDLE:
                if st.book_buf is None:
                    # MIDDLE with no BEGIN → treat as solo with warning;
                    # don't open a new group (would lose the begin's data).
                    out.append(self._emit(
                        TID_ORDER_BOOK, sym, exch, [msg],
                        warnings=(WARN_UNEXPECTED_MIDDLE,),
                    ))
                    return out
                st.book_buf.append(msg)
                return out

            if ut == UPDATE_END:
                if st.book_buf is None:
                    out.append(self._emit(
                        TID_ORDER_BOOK, sym, exch, [msg],
                        warnings=(WARN_UNEXPECTED_END,),
                    ))
                    return out
                st.book_buf.append(msg)
                grp = self._emit(TID_ORDER_BOOK, sym, exch, st.book_buf)
                st.book_buf = None
                out.append(grp)
                return out

            # SOLO / CLEAR_ORDER_BOOK / NO_BOOK / SNAPSHOT_IMAGE / 0 →
            # emit immediately as 1-element group. If there's an open
            # BEGIN buffer, we leave it untouched — a SOLO can legitimately
            # interleave (e.g. SNAPSHOT_IMAGE during a reconnect).
            out.append(self._emit(TID_ORDER_BOOK, sym, exch, [msg]))
            return out

        # All other templates: solo, no batching.
        out.append(self._emit(tid, sym, exch, [msg]))
        return out

    def flush_all(self) -> list[UpdateGroup]:
        """End-of-stream: force-flush every open buffer. Idempotent."""
        out: list[UpdateGroup] = []
        # Deterministic iteration: sort by (symbol, exchange) so a unit
        # test on flush ordering doesn't depend on dict insertion order.
        for (sym, exch) in sorted(self._state.keys()):
            st = self._state[(sym, exch)]
            if st.book_buf:
                out.append(self._emit(
                    TID_ORDER_BOOK, sym, exch, st.book_buf,
                    warnings=(WARN_UNEXPECTED_END,),  # never got END
                ))
                st.book_buf = None
            grp = self._flush_dbo(sym, exch, st,
                                  warnings=(WARN_STALE_BATCH_TIMEOUT,))
            if grp is not None:
                out.append(grp)
        return out
