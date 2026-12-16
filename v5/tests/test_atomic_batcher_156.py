"""Atomic batching tests for template 156 (OrderBook BEGIN/MIDDLE/END/SOLO)."""
from v5.parser.proto_dispatch import V5IRMsg
from v5.sequencer.atomic_batcher import (
    AtomicBatcher,
    UpdateGroup,
    TID_ORDER_BOOK,
    UPDATE_BEGIN,
    UPDATE_MIDDLE,
    UPDATE_END,
    UPDATE_SOLO,
    UPDATE_CLEAR_ORDER_BOOK,
    UPDATE_NO_BOOK,
    UPDATE_SNAPSHOT_IMAGE,
    WARN_UNEXPECTED_BEGIN,
    WARN_UNEXPECTED_MIDDLE,
    WARN_UNEXPECTED_END,
)


# ---------------------------------------------------------------------------
# Fake-msg helpers (avoid coupling tests to the full pb2 stack — we only
# need an object with the attributes AtomicBatcher reads off `raw`).
# ---------------------------------------------------------------------------
class _FakeProto:
    def __init__(self, update_type: int = 0):
        self.update_type = update_type


def _mk(tid: int, *, ts: int = 1_000_000_000, recv: int = 1_000_000_000,
        update_type: int = 0, symbol: str = "NQM6",
        exchange: str = "CME") -> V5IRMsg:
    return V5IRMsg(
        template_id=tid,
        template_name=f"tid{tid}",
        ts_event_ns=ts,
        ts_recv_ns=recv,
        symbol=symbol,
        exchange=exchange,
        raw=_FakeProto(update_type=update_type),
    )


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------
class TestSoloLike:
    def test_solo_emits_immediately(self):
        b = AtomicBatcher()
        msg = _mk(TID_ORDER_BOOK, update_type=UPDATE_SOLO, ts=100)
        groups = b.process(msg)
        assert len(groups) == 1
        assert groups[0].template_id == TID_ORDER_BOOK
        assert len(groups[0].members) == 1
        assert groups[0].members[0] is msg
        assert groups[0].group_ts_event_ns == 100
        assert groups[0].warnings == ()

    def test_clear_emits_immediately(self):
        b = AtomicBatcher()
        groups = b.process(_mk(TID_ORDER_BOOK,
                               update_type=UPDATE_CLEAR_ORDER_BOOK))
        assert len(groups) == 1
        assert len(groups[0].members) == 1

    def test_no_book_emits_immediately(self):
        b = AtomicBatcher()
        groups = b.process(_mk(TID_ORDER_BOOK, update_type=UPDATE_NO_BOOK))
        assert len(groups) == 1

    def test_snapshot_image_emits_immediately(self):
        b = AtomicBatcher()
        groups = b.process(_mk(TID_ORDER_BOOK,
                               update_type=UPDATE_SNAPSHOT_IMAGE))
        assert len(groups) == 1


class TestBeginMiddleEnd:
    def test_begin_middle_end_produces_one_group(self):
        b = AtomicBatcher()
        ts_b = 1_000_000_000
        ts_m = 1_000_001_000
        ts_e = 1_000_002_000
        assert b.process(_mk(TID_ORDER_BOOK, ts=ts_b,
                             update_type=UPDATE_BEGIN)) == []
        assert b.process(_mk(TID_ORDER_BOOK, ts=ts_m,
                             update_type=UPDATE_MIDDLE)) == []
        groups = b.process(_mk(TID_ORDER_BOOK, ts=ts_e,
                               update_type=UPDATE_END))
        assert len(groups) == 1
        g = groups[0]
        assert g.template_id == TID_ORDER_BOOK
        assert len(g.members) == 3
        # ts = max of members
        assert g.group_ts_event_ns == ts_e
        # group_seq is monotonic starting from 0
        assert g.group_seq == 0
        assert g.warnings == ()

    def test_begin_end_no_middle(self):
        """BEGIN immediately followed by END is a legal 2-element group."""
        b = AtomicBatcher()
        assert b.process(_mk(TID_ORDER_BOOK, update_type=UPDATE_BEGIN)) == []
        groups = b.process(_mk(TID_ORDER_BOOK, update_type=UPDATE_END))
        assert len(groups) == 1
        assert len(groups[0].members) == 2

    def test_two_sequential_atomic_groups(self):
        b = AtomicBatcher()
        b.process(_mk(TID_ORDER_BOOK, update_type=UPDATE_BEGIN))
        first = b.process(_mk(TID_ORDER_BOOK, update_type=UPDATE_END))
        b.process(_mk(TID_ORDER_BOOK, update_type=UPDATE_BEGIN))
        second = b.process(_mk(TID_ORDER_BOOK, update_type=UPDATE_END))
        assert first[0].group_seq == 0
        assert second[0].group_seq == 1


class TestWarnings:
    def test_middle_without_begin(self):
        b = AtomicBatcher()
        groups = b.process(_mk(TID_ORDER_BOOK, update_type=UPDATE_MIDDLE))
        assert len(groups) == 1
        assert groups[0].warnings == (WARN_UNEXPECTED_MIDDLE,)

    def test_end_without_begin(self):
        b = AtomicBatcher()
        groups = b.process(_mk(TID_ORDER_BOOK, update_type=UPDATE_END))
        assert len(groups) == 1
        assert groups[0].warnings == (WARN_UNEXPECTED_END,)

    def test_begin_while_already_open(self):
        b = AtomicBatcher()
        b.process(_mk(TID_ORDER_BOOK, update_type=UPDATE_BEGIN))
        b.process(_mk(TID_ORDER_BOOK, update_type=UPDATE_MIDDLE))
        # Second BEGIN: force-flushes old buffer with warning, opens new
        groups = b.process(_mk(TID_ORDER_BOOK, update_type=UPDATE_BEGIN))
        assert len(groups) == 1
        assert groups[0].warnings == (WARN_UNEXPECTED_BEGIN,)
        assert len(groups[0].members) == 2  # original BEGIN + MIDDLE


class TestProductIsolation:
    def test_different_symbols_dont_interleave(self):
        b = AtomicBatcher()
        # Symbol A opens a group
        assert b.process(_mk(TID_ORDER_BOOK, symbol="A",
                             update_type=UPDATE_BEGIN)) == []
        # Symbol B opens AND closes a group
        assert b.process(_mk(TID_ORDER_BOOK, symbol="B",
                             update_type=UPDATE_BEGIN)) == []
        bg = b.process(_mk(TID_ORDER_BOOK, symbol="B",
                           update_type=UPDATE_END))
        assert len(bg) == 1
        assert bg[0].symbol == "B"
        assert len(bg[0].members) == 2
        # Symbol A closes its group; should NOT see any B data
        ag = b.process(_mk(TID_ORDER_BOOK, symbol="A",
                           update_type=UPDATE_END))
        assert len(ag) == 1
        assert ag[0].symbol == "A"
        assert len(ag[0].members) == 2


class TestFlushAll:
    def test_open_begin_force_flushed_with_warning(self):
        b = AtomicBatcher()
        b.process(_mk(TID_ORDER_BOOK, update_type=UPDATE_BEGIN))
        b.process(_mk(TID_ORDER_BOOK, update_type=UPDATE_MIDDLE))
        groups = b.flush_all()
        assert len(groups) == 1
        assert WARN_UNEXPECTED_END in groups[0].warnings
        assert len(groups[0].members) == 2
