"""Translator tests for tid 116 snapshot (STRICT + RECONCILE) — spec §3."""
from v5.translator.rithmic_to_dbn import Translator
from v5.translator.snapshot_reconciler import SnapshotMode
from v5.translator.mbo_msg import F_SNAPSHOT, F_LAST
from v5.tests._translator_helpers import (
    FakeSnapshotProto, FakeDboProto,
    make_snapshot_group, make_dbo_group,
)


TICK = 0.25


def _build_snapshot(orders):
    """orders: list of (side, price, size, oid)."""
    p = FakeSnapshotProto()
    for (side, price, size, oid) in orders:
        p.add_order(side=side, price=price, size=size, oid=oid)
    return p


class TestStrictMode:
    def test_strict_empty_book_emits_R_and_adds(self):
        t = Translator(tick_size=TICK, snapshot_mode=SnapshotMode.STRICT)
        snap = _build_snapshot([
            ("B", 99.75, 3, "1"),
            ("B", 99.50, 5, "2"),
            ("A", 100.25, 4, "3"),
        ])
        out = t.translate(make_snapshot_group(snap, ts=1_000_000))
        # 1 Reset + 3 Adds
        assert len(out) == 4
        assert out[0].action == "R"
        for m in out[1:]:
            assert m.action == "A"
        # All flagged F_SNAPSHOT
        for m in out:
            assert (m.flags & F_SNAPSHOT) != 0
        # Last gets F_LAST
        assert (out[-1].flags & F_LAST) != 0
        # Earlier records DON'T have F_LAST
        for m in out[:-1]:
            assert (m.flags & F_LAST) == 0
        # Book populated
        assert t.book.order_count() == 3

    def test_strict_clears_existing_book(self):
        t = Translator(tick_size=TICK, snapshot_mode=SnapshotMode.STRICT)
        # Pre-populate
        t.translate(make_dbo_group(
            self._mk_new(99.0, 5, "999", "B"), ts=500_000, group_seq=0))
        assert t.book.order_count() == 1
        snap = _build_snapshot([("B", 99.75, 3, "1")])
        t.translate(make_snapshot_group(snap, ts=1_000_000, group_seq=1))
        # Old order gone, new one in
        assert not t.book.has(999)
        assert t.book.has(1)

    @staticmethod
    def _mk_new(price, size, oid, side):
        p = FakeDboProto()
        p.add_event(ut=1, txn=(1 if side == "B" else 2),
                    price=price, size=size, oid=oid)
        return p


class TestReconcileMode:
    def test_reconcile_with_no_diff_emits_no_records(self):
        t = Translator(tick_size=TICK, snapshot_mode=SnapshotMode.RECONCILE)
        # Pre-populate
        t.translate(make_dbo_group(
            self._mk_new(99.0, 5, "1", "B"), ts=500_000, group_seq=0))
        # Snapshot matches book exactly
        snap = _build_snapshot([("B", 99.0, 5, "1")])
        out = t.translate(make_snapshot_group(snap, ts=1_000_000,
                                              group_seq=1))
        assert out == []

    def test_reconcile_size_diff_emits_modify(self):
        t = Translator(tick_size=TICK, snapshot_mode=SnapshotMode.RECONCILE)
        t.translate(make_dbo_group(
            self._mk_new(99.0, 5, "1", "B"), ts=500_000, group_seq=0))
        snap = _build_snapshot([("B", 99.0, 8, "1")])
        out = t.translate(make_snapshot_group(snap, ts=1_000_000,
                                              group_seq=1))
        assert len(out) == 1
        assert out[0].action == "M"
        assert out[0].size == 8

    def test_reconcile_missing_from_snapshot_emits_cancel(self):
        t = Translator(tick_size=TICK, snapshot_mode=SnapshotMode.RECONCILE)
        t.translate(make_dbo_group(
            self._mk_new(99.0, 5, "1", "B"), ts=500_000, group_seq=0))
        t.translate(make_dbo_group(
            self._mk_new(99.25, 7, "2", "B"), ts=600_000, group_seq=1))
        # Snapshot only has order 1
        snap = _build_snapshot([("B", 99.0, 5, "1")])
        out = t.translate(make_snapshot_group(snap, ts=1_000_000,
                                              group_seq=2))
        # Should emit C for order 2
        assert any(m.action == "C" and m.order_id == 2 for m in out)
        assert not t.book.has(2)
        assert t.book.has(1)

    def test_reconcile_new_in_snapshot_emits_add(self):
        t = Translator(tick_size=TICK, snapshot_mode=SnapshotMode.RECONCILE)
        # Empty book → but RECONCILE forces strict on empty per
        # _handle_snapshot logic ("OR self.book.is_empty()").
        # So test with a pre-populated, different book.
        t.translate(make_dbo_group(
            self._mk_new(99.0, 5, "1", "B"), ts=500_000, group_seq=0))
        snap = _build_snapshot([
            ("B", 99.0, 5, "1"),
            ("A", 100.25, 3, "2"),  # new!
        ])
        out = t.translate(make_snapshot_group(snap, ts=1_000_000,
                                              group_seq=1))
        # Should emit one A for order 2 only
        assert len(out) == 1
        assert out[0].action == "A"
        assert out[0].order_id == 2

    @staticmethod
    def _mk_new(price, size, oid, side):
        p = FakeDboProto()
        p.add_event(ut=1, txn=(1 if side == "B" else 2),
                    price=price, size=size, oid=oid)
        return p
