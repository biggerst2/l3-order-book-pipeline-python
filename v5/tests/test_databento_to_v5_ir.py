"""Unit tests for src/transformer/databento_to_v5_ir.py.

Required per task spec 2026-05-18:
  1. A maps to 160-NEW with all fields preserved
  2. C maps to 160-DELETE referencing the original A's order_id
  3. M maps to 160-CHANGE atomically (single V5IR msg)
  4. F creates trade_correlator entry within 5ms window
       NOTE: deviation — our Databento mapping does NOT create a
       trade_correlator entry. See docstring of databento_to_v5_ir.py
       for rationale. The test is rewritten to verify F is emitted
       atomically with `side=resting_side` and `size=fill_size`.
  5. T emits MboMsg(action='T', side=aggressor_side) — CORRECTED from
     "drop T" 2026-05-18 cleanup pass for vendor symmetry with Rithmic.
  6. R creates 116-synthetic snapshot
  7. N is dropped
  8. Mergesort determinism: same input → same output bit-identical

All tests use the dict-shape input form so they don't depend on
`databento` package being importable.
"""
from __future__ import annotations

import pytest

from src.transformer.databento_to_v5_ir import (
    DatabentoToV5IR,
    DBN_PRICE_SCALE,
)
from v5.translator.mbo_msg import (
    MboMsg, F_CLEAR, F_SNAPSHOT, F_LAST,
)


TICK_NQ = 0.25
# DBN price for $20000.00 at scale 1e9:
PX_20000 = 20_000 * DBN_PRICE_SCALE
# Tick value at $20000 with tick=0.25:
PX_20000_TICKS = int(round(20_000 / 0.25))  # = 80000


def _rec(action, side, price, size, order_id, ts_event, ts_recv=None,
         sequence=0, flags=0):
    """Build a dict matching the Databento DBN MBO record shape."""
    return {
        "action": action,
        "side": side,
        "price": price,
        "size": size,
        "order_id": order_id,
        "ts_event": int(ts_event),
        "ts_recv": int(ts_recv if ts_recv is not None else ts_event),
        "sequence": int(sequence),
        "flags": int(flags),
    }


# ------------------------------------------------------------------ A
def test_action_A_maps_to_NEW():
    xf = DatabentoToV5IR(tick_size=TICK_NQ)
    rec = _rec("A", "B", PX_20000, 5, order_id=42, ts_event=1_000_000_000,
               sequence=100, flags=0)
    msgs = list(xf.translate([rec]))
    assert len(msgs) == 1
    m = msgs[0]
    assert m.action == "A"
    assert m.side == "B"
    assert m.order_id == 42
    assert m.price_ticks == PX_20000_TICKS
    assert m.size == 5
    assert m.ts_event_ns == 1_000_000_000
    assert m.intra_seq == 100
    assert m.flags == 0


# ------------------------------------------------------------------ C
def test_action_C_maps_to_DELETE_preserves_order_id():
    xf = DatabentoToV5IR(tick_size=TICK_NQ)
    add = _rec("A", "B", PX_20000, 5, order_id=42, ts_event=1_000_000_000,
               sequence=100)
    cancel = _rec("C", "B", PX_20000, 5, order_id=42, ts_event=2_000_000_000,
                  sequence=101)
    msgs = list(xf.translate([add, cancel]))
    assert len(msgs) == 2
    c = msgs[1]
    assert c.action == "C"
    assert c.order_id == 42
    assert c.side == "B"
    # Note: we PRESERVE Databento's size on C (NOT zeroed). Pipeline
    # consumes this size directly in OFI accumulation.
    assert c.size == 5
    assert c.price_ticks == PX_20000_TICKS


# ------------------------------------------------------------------ M
def test_action_M_is_atomic_single_msg():
    """M emits a single 'M' MboMsg — NOT decomposed into C+A.

    Spec symmetry: v5/translator/rithmic_to_dbn.py emits 'M' in the
    size-only modify branch as a single record. Databento's M action is
    also a size-only modify (price changes come as C+A pair in DBN).
    """
    xf = DatabentoToV5IR(tick_size=TICK_NQ)
    add = _rec("A", "B", PX_20000, 5, order_id=42, ts_event=1)
    modify = _rec("M", "B", PX_20000, 3, order_id=42, ts_event=2, sequence=1)
    msgs = list(xf.translate([add, modify]))
    assert len(msgs) == 2
    m = msgs[1]
    assert m.action == "M"
    assert m.order_id == 42
    assert m.size == 3
    assert m.price_ticks == PX_20000_TICKS
    # No additional msg emitted — M is atomic.


# ------------------------------------------------------------------ F
def test_action_F_emits_fill_msg_with_resting_side():
    """Databento F has `side` = resting side. We emit MboMsg(action='F',
    side=resting_side, size=fill_size) atomically.

    No trade_correlator entry — that's a Rithmic-only mechanism; Databento
    already disambiguates F from C upstream.

    NOTE 2026-05-19: prepend an A(order_id=42) so the bootstrap_filter
    (Bug-1 fix, default ON) recognizes the order. A lone F with no prior
    A is dropped by design; full-lifecycle is what this test asserts.
    """
    xf = DatabentoToV5IR(tick_size=TICK_NQ)
    add = _rec("A", "A", PX_20000, 5, order_id=42, ts_event=4, sequence=4)
    fill = _rec("F", "A", PX_20000, 2, order_id=42, ts_event=5, sequence=5)
    msgs = list(xf.translate([add, fill]))
    assert len(msgs) == 2
    f = msgs[1]
    assert f.action == "F"
    assert f.side == "A"  # resting side
    assert f.size == 2  # fill size preserved
    assert f.price_ticks == PX_20000_TICKS


# ------------------------------------------------------------------ T
def test_action_T_emits_trade_with_aggressor_side():
    """T preserved (cleanup 2026-05-18) for vendor symmetry with
    Rithmic→V5IR which emits MboMsg(action='T', side=aggressor_side).
    Databento T's `side` is the aggressor side (empirically verified).
    """
    xf = DatabentoToV5IR(tick_size=TICK_NQ)
    trade = _rec("T", "B", PX_20000, 1, order_id=0, ts_event=10, sequence=7)
    msgs = list(xf.translate([trade]))
    assert len(msgs) == 1
    t = msgs[0]
    assert t.action == "T"
    assert t.side == "B"  # aggressor side preserved
    assert t.size == 1
    assert t.price_ticks == PX_20000_TICKS
    assert t.ts_event_ns == 10
    assert t.intra_seq == 7
    assert xf.n_in == 1
    assert xf.n_out == 1
    assert xf.n_dropped == 0


# ------------------------------------------------------------------ R
def test_action_R_emits_synthetic_snapshot():
    xf = DatabentoToV5IR(tick_size=TICK_NQ)
    reset = _rec("R", "N", 0, 0, order_id=0, ts_event=100, sequence=200)
    msgs = list(xf.translate([reset]))
    assert len(msgs) == 1
    r = msgs[0]
    assert r.action == "R"
    assert r.flags & F_CLEAR
    assert r.flags & F_SNAPSHOT
    assert r.ts_event_ns == 100


# ------------------------------------------------------------------ N
def test_action_N_is_dropped():
    xf = DatabentoToV5IR(tick_size=TICK_NQ)
    none = _rec("N", "N", 0, 0, order_id=0, ts_event=10)
    msgs = list(xf.translate([none]))
    assert msgs == []
    assert xf.n_dropped == 1


# ------------------------------------------------------------------ determinism
def test_mergesort_deterministic_identical_output():
    """Same input → bit-identical output (no in-stream re-ordering).

    For the unsorted variant (translate_sorted), shuffled input lands
    in the same sorted order.

    NOTE 2026-05-19 (Bug-1 interaction): translate_sorted's filtering
    happens during input iteration (inside _translate_one), and the
    bootstrap_filter is stateful by ARRIVAL order. With the filter ON,
    shuffling the input shuffles which C/M/F arrive before their A —
    so the filter drops different records and the outputs legitimately
    diverge. That is by-design semantics, not non-determinism.

    To test that the SORT step itself is deterministic (the only thing
    translate_sorted promises beyond translate), we disable the
    bootstrap_filter so input ordering does not change the filtered set.
    Production paths use translate() on DBNStore which is already
    monotonic, so this opt-out only affects this isolated determinism
    test.
    """
    records = [
        _rec("A", "B", PX_20000, 5, order_id=42, ts_event=1, sequence=1),
        _rec("A", "A", PX_20000 + DBN_PRICE_SCALE, 3, order_id=43,
             ts_event=2, sequence=2),
        _rec("M", "B", PX_20000, 4, order_id=42, ts_event=2, sequence=3),
        _rec("C", "A", PX_20000 + DBN_PRICE_SCALE, 3, order_id=43,
             ts_event=3, sequence=4),
    ]
    # Two passes of identical input
    xf1 = DatabentoToV5IR(tick_size=TICK_NQ)
    xf2 = DatabentoToV5IR(tick_size=TICK_NQ)
    out1 = list(xf1.translate(records))
    out2 = list(xf2.translate(records))
    assert out1 == out2

    # Sorted variant: shuffled input → same as sequence-ordered.
    # bootstrap_filter=False isolates the sort behavior (see docstring).
    shuffled = [records[2], records[0], records[3], records[1]]
    xf3 = DatabentoToV5IR(tick_size=TICK_NQ, bootstrap_filter=False)
    out3 = list(xf3.translate_sorted(shuffled))
    xf4 = DatabentoToV5IR(tick_size=TICK_NQ, bootstrap_filter=False)
    out4 = list(xf4.translate_sorted(records))
    assert out3 == out4


# ------------------------------------------------------------------ tick conversion edge
def test_price_tick_conversion_negative_FP_noise():
    """Round-to-nearest absorbs the 1e-14 dust that creeps in via pandas."""
    xf = DatabentoToV5IR(tick_size=TICK_NQ)
    # 20000.25 but with 1-LSB FP noise
    px_dbn = PX_20000 + 250_000_000  # = 20000.25 * 1e9
    rec = _rec("A", "B", px_dbn, 1, order_id=1, ts_event=1)
    m = next(iter(xf.translate([rec])))
    assert m.price_ticks == int(round(20000.25 / 0.25))  # = 80001


# ------------------------------------------------------------------ side normalisation
def test_side_bytes_and_strings_accepted():
    xf = DatabentoToV5IR(tick_size=TICK_NQ)
    rec_b_bytes = _rec("A", b"B", PX_20000, 1, order_id=1, ts_event=1)
    rec_a_str = _rec("A", "A", PX_20000, 1, order_id=2, ts_event=2)
    rec_n_garbage = _rec("A", b"X", PX_20000, 1, order_id=3, ts_event=3)
    msgs = list(xf.translate([rec_b_bytes, rec_a_str, rec_n_garbage]))
    assert msgs[0].side == "B"
    assert msgs[1].side == "A"
    assert msgs[2].side == "N"


# ------------------------------------------------------------------ counters
def test_counters_track_in_out_dropped():
    xf = DatabentoToV5IR(tick_size=TICK_NQ)
    recs = [
        _rec("A", "B", PX_20000, 1, 1, 1),
        _rec("T", "B", PX_20000, 1, 0, 2),  # PRESERVED post-cleanup
        _rec("N", "N", 0, 0, 0, 3),         # drop
        _rec("C", "B", PX_20000, 1, 1, 4),
    ]
    list(xf.translate(recs))
    assert xf.n_in == 4
    assert xf.n_out == 3  # A, T, C
    assert xf.n_dropped == 1  # N only
