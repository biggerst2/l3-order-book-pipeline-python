"""Databento MBO record dataclass for V5.

Matches the Databento DBN MBO record layout used downstream by the
feature pipeline + replay harness (spec v2.1 §3 Deliverable A "Databento
mapping" + cross-reference table). Pure data, no methods.

Field semantics:

    action: one of 'A' (Add), 'C' (Cancel), 'M' (Modify), 'R' (Reset/Clear),
            'T' (Trade), 'F' (Fill), 'N' (None / informational).
            See Databento DBN-MBO docs.

    side:   one of 'B' (Bid / buy side), 'A' (Ask / sell side),
            'N' (None — used for ambiguous trades whose aggressor cannot
            be determined; excluded from OFI accumulation per spec §16).

    order_id: uint64. 0 sentinel for trade records that don't reference a
              specific resting order, and for clears.

    price_ticks: INT64 INTEGER TICKS.
        Spec §14: "Prices stored as int64 ticks." We deliberately do NOT
        use the Databento `1e9` fixed-point convention here — at the
        translator boundary we want exact-integer comparison against the
        L3 book (which is itself integer-tick keyed). Conversion to/from
        the Databento on-disk 1e9 format is the responsibility of a
        downstream serializer if needed.

    size: int32. Number of contracts. 0 valid only for Cancel ('C') and
          Clear ('R').

    ts_event_ns: int64 nanoseconds since UTC epoch — matching-engine ts
                 (Rithmic source_ssboe*1e9 + source_nsecs). Spec §11.

    ts_recv_ns:  int64 ns capture-server recv ts (preserved from the
                 daemon RMB0 header). Used for latency diagnostics.

    intra_seq: deterministic per-group sequence
               `parent_msg_seq * 1024 + element_index` (spec §5).
               Unique across the whole session under the chunk-1
               INTRA_SEQ_STRIDE invariant.

    flags: bitfield, see module constants below. Multiple bits may be set
           (e.g. F_LAST | F_SNAPSHOT on the final record of a 116 bootstrap).

Frozen + slots = immutable + low memory footprint. The translator emits
many millions of these per session; the slots saving is ~30% per instance
vs default-dict layout.
"""
from __future__ import annotations

from dataclasses import dataclass

# Flag bits (spec §3 Deliverable A + V4-issue cross-reference table)
F_LAST: int = 1                   # last record in this UpdateGroup
F_SNAPSHOT: int = 2               # record emitted from a 116 bootstrap
F_CLEAR: int = 4                  # paired with action='R'
F_PUBLISHER_SPECIFIC: int = 8     # see spec §3.5 — set during BLACKOUT so
                                  # downstream features can NaN-out


@dataclass(frozen=True, slots=True)
class MboMsg:
    """One Databento-MBO record. See module docstring for field semantics."""
    action: str          # 'A', 'C', 'M', 'R', 'T', 'F', 'N'
    side: str            # 'B', 'A', 'N'
    order_id: int        # uint64 (0 for trades/clears)
    price_ticks: int     # int64
    size: int            # int32
    ts_event_ns: int     # int64 (UTC ns)
    ts_recv_ns: int      # int64 (UTC ns)
    intra_seq: int       # int
    flags: int           # bitfield (F_LAST | F_SNAPSHOT | F_CLEAR | F_PUBLISHER_SPECIFIC)


def with_flag(msg: MboMsg, bit: int) -> MboMsg:
    """Return a copy of `msg` with `bit` set in `flags`.

    Helper because MboMsg is frozen — used by Translator to set F_LAST on
    the last record per UpdateGroup, and F_PUBLISHER_SPECIFIC during
    BLACKOUT, without exposing a mutable path.
    """
    return MboMsg(
        action=msg.action,
        side=msg.side,
        order_id=msg.order_id,
        price_ticks=msg.price_ticks,
        size=msg.size,
        ts_event_ns=msg.ts_event_ns,
        ts_recv_ns=msg.ts_recv_ns,
        intra_seq=msg.intra_seq,
        flags=msg.flags | bit,
    )
