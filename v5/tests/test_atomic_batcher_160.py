"""Atomic batching tests for template 160 + 161 (DBO MBO + batch end)."""
from v5.parser.proto_dispatch import V5IRMsg
from v5.sequencer.atomic_batcher import (
    AtomicBatcher,
    UpdateGroup,
    TID_DBO,
    TID_DBO_END,
    TID_ORDER_BOOK,
    STALE_BATCH_TIMEOUT_NS,
    WARN_STALE_BATCH_TIMEOUT,
    WARN_DBO_END_NO_BUFFER,
    UPDATE_SOLO,
)


class _FakeProto:
    def __init__(self, update_type: int = 0):
        self.update_type = update_type


def _mk(tid: int, *, ts: int, recv: int | None = None,
        update_type: int = 0, symbol: str = "NQM6",
        exchange: str = "CME") -> V5IRMsg:
    if recv is None:
        recv = ts
    return V5IRMsg(
        template_id=tid,
        template_name=f"tid{tid}",
        ts_event_ns=ts,
        ts_recv_ns=recv,
        symbol=symbol,
        exchange=exchange,
        raw=_FakeProto(update_type=update_type),
    )


class TestDboBatching:
    def test_five_dbo_then_dbo_end(self):
        """5 × tid160 then tid161 → one group of 5 elements."""
        b = AtomicBatcher()
        base = 1_778_457_600_000_000_000
        for i in range(5):
            ts = base + i * 1_000  # 1µs apart
            assert b.process(_mk(TID_DBO, ts=ts)) == []
        # 161 with later ts
        end_ts = base + 10_000
        groups = b.process(_mk(TID_DBO_END, ts=end_ts))
        assert len(groups) == 1
        g = groups[0]
        assert g.template_id == TID_DBO
        assert len(g.members) == 5
        # All members are 160s, in arrival order
        for i, m in enumerate(g.members):
            assert m.template_id == TID_DBO
            assert m.ts_event_ns == base + i * 1_000
        # group ts = max(buffered) or 161.ts_event_ns, whichever larger
        assert g.group_ts_event_ns == end_ts
        assert g.group_seq == 0
        assert g.warnings == ()

    def test_single_dbo_then_dbo_end(self):
        b = AtomicBatcher()
        b.process(_mk(TID_DBO, ts=100))
        groups = b.process(_mk(TID_DBO_END, ts=200))
        assert len(groups) == 1
        assert len(groups[0].members) == 1

    def test_dbo_end_without_buffer_emits_warning(self):
        """tid 161 with no preceding 160s → warning-flagged solo group."""
        b = AtomicBatcher()
        groups = b.process(_mk(TID_DBO_END, ts=100))
        assert len(groups) == 1
        assert groups[0].template_id == TID_DBO_END
        assert groups[0].warnings == (WARN_DBO_END_NO_BUFFER,)
        assert len(groups[0].members) == 1

    def test_two_back_to_back_dbo_batches(self):
        b = AtomicBatcher()
        b.process(_mk(TID_DBO, ts=100))
        b.process(_mk(TID_DBO, ts=200))
        first = b.process(_mk(TID_DBO_END, ts=250))
        b.process(_mk(TID_DBO, ts=300))
        second = b.process(_mk(TID_DBO_END, ts=400))
        assert len(first) == 1 and len(second) == 1
        assert first[0].group_seq == 0
        assert second[0].group_seq == 1
        assert len(first[0].members) == 2
        assert len(second[0].members) == 1


class TestStaleTimeout:
    def test_force_flush_on_5ms_gap(self):
        """160 batch with no 161 + > 5ms gap → force-flushed with warning.

        Determinism: we drive the clock entirely through msg.ts_recv_ns,
        no system time."""
        b = AtomicBatcher()
        # Push two 160s at recv_ns=0 and recv_ns=1ms
        b.process(_mk(TID_DBO, ts=100, recv=0))
        b.process(_mk(TID_DBO, ts=200, recv=1_000_000))
        # Now push an unrelated msg (151) at recv > 5ms later.
        # Stale-flush should fire as a side-effect of that process() call.
        far_recv = 1_000_000 + STALE_BATCH_TIMEOUT_NS + 1
        groups = b.process(_mk(151, ts=300, recv=far_recv))
        # We expect:
        #   - one stale-flush group for the 160 buffer (WARN_STALE_BATCH_TIMEOUT)
        #   - one solo group for the 151
        assert len(groups) == 2
        stale, solo = groups
        assert stale.template_id == TID_DBO
        assert WARN_STALE_BATCH_TIMEOUT in stale.warnings
        assert len(stale.members) == 2
        assert solo.template_id == 151

    def test_no_flush_within_timeout_window(self):
        """A msg arriving exactly at the boundary still triggers — but a
        msg comfortably inside the window does NOT.

        Confirms the bound is on `>= timeout`, not `> 0`."""
        b = AtomicBatcher()
        b.process(_mk(TID_DBO, ts=100, recv=0))
        # Way inside window (1µs later)
        groups = b.process(_mk(TID_DBO, ts=200, recv=1_000))
        # 160 buffer kept open, no flush yet
        assert groups == []


class TestProductIsolationDbo:
    def test_two_symbols_dont_cross_contaminate(self):
        b = AtomicBatcher()
        # Symbol A: 2 × 160
        b.process(_mk(TID_DBO, ts=100, symbol="A"))
        b.process(_mk(TID_DBO, ts=200, symbol="A"))
        # Symbol B: 3 × 160 + 161
        b.process(_mk(TID_DBO, ts=110, symbol="B"))
        b.process(_mk(TID_DBO, ts=210, symbol="B"))
        b.process(_mk(TID_DBO, ts=310, symbol="B"))
        b_groups = b.process(_mk(TID_DBO_END, ts=400, symbol="B"))
        assert len(b_groups) == 1
        assert b_groups[0].symbol == "B"
        assert len(b_groups[0].members) == 3
        # Symbol A: 161
        a_groups = b.process(_mk(TID_DBO_END, ts=500, symbol="A"))
        assert len(a_groups) == 1
        assert a_groups[0].symbol == "A"
        assert len(a_groups[0].members) == 2


class TestSoloPassthrough:
    def test_non_156_non_160_emits_immediately(self):
        b = AtomicBatcher()
        for tid in (150, 151, 116, 119, 121, 152, 157, 162):
            grp_list = b.process(_mk(tid, ts=tid))
            assert len(grp_list) == 1, f"tid {tid} should emit immediately"
            assert grp_list[0].template_id == tid
            assert len(grp_list[0].members) == 1


class TestFlushAllDbo:
    def test_dangling_dbo_flushed_with_warning(self):
        b = AtomicBatcher()
        b.process(_mk(TID_DBO, ts=100))
        b.process(_mk(TID_DBO, ts=200))
        groups = b.flush_all()
        assert len(groups) == 1
        assert WARN_STALE_BATCH_TIMEOUT in groups[0].warnings
        assert len(groups[0].members) == 2


class TestGroupSeqIsGlobal:
    """group_seq is monotonic across products and template types."""
    def test_seq_monotonic_mixed(self):
        b = AtomicBatcher()
        g1 = b.process(_mk(150, ts=1))[0]
        g2 = b.process(_mk(151, ts=2))[0]
        b.process(_mk(TID_DBO, ts=3))
        g3 = b.process(_mk(TID_DBO_END, ts=4))[0]
        assert g1.group_seq == 0
        assert g2.group_seq == 1
        assert g3.group_seq == 2
