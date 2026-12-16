"""Blackout tests (spec §3.5, §5)."""
from v5.translator.rithmic_to_dbn import Translator
from v5.translator.blackout import BlackoutManager, BLACKOUT_RECOVERY_NS
from v5.translator.mbo_msg import F_PUBLISHER_SPECIFIC
from v5.translator._minimal_book import MinimalBook
from v5.tests._translator_helpers import FakeDboProto, make_dbo_group


TICK = 0.25


def _add_event(price, size, oid, side):
    p = FakeDboProto()
    p.add_event(ut=1, txn=(1 if side == "B" else 2),
                price=price, size=size, oid=oid)
    return p


class TestCrossDetection:
    def test_new_crossing_book_triggers_blackout_no_eviction(self):
        t = Translator(tick_size=TICK)
        # Bid at 100, ask at 100.25
        t.translate(make_dbo_group(
            _add_event(100.00, 5, "1", "B"), ts=1_000_000, group_seq=0))
        t.translate(make_dbo_group(
            _add_event(100.25, 5, "2", "A"), ts=1_100_000, group_seq=1))
        assert not t.blackout.active
        # Now a NEW bid at 100.25 — crosses the ask
        t.translate(make_dbo_group(
            _add_event(100.25, 3, "3", "B"), ts=1_200_000, group_seq=2))
        assert t.blackout.active
        # The original ask should STILL be in the book (no eviction)
        assert t.book.has(2)
        # The crossing bid is also added (spec §5)
        assert t.book.has(3)

    def test_blackout_flag_in_emitted_records(self):
        """During blackout, emitted MboMsg get F_PUBLISHER_SPECIFIC."""
        t = Translator(tick_size=TICK)
        # Seed book
        t.translate(make_dbo_group(_add_event(100.00, 5, "1", "B"),
                                   ts=1_000_000, group_seq=0))
        t.translate(make_dbo_group(_add_event(100.25, 5, "2", "A"),
                                   ts=1_100_000, group_seq=1))
        # Cross
        out = t.translate(make_dbo_group(
            _add_event(100.25, 3, "3", "B"), ts=1_200_000, group_seq=2))
        # The crossing record itself flagged
        assert (out[0].flags & F_PUBLISHER_SPECIFIC) != 0


class TestRecovery:
    def test_cross_resolved_within_5ms_clears_blackout(self):
        t = Translator(tick_size=TICK)
        t.translate(make_dbo_group(_add_event(100.00, 5, "1", "B"),
                                   ts=1_000_000, group_seq=0))
        t.translate(make_dbo_group(_add_event(100.25, 5, "2", "A"),
                                   ts=1_100_000, group_seq=1))
        # Cross by adding crossing bid
        t.translate(make_dbo_group(_add_event(100.25, 3, "3", "B"),
                                   ts=1_200_000, group_seq=2))
        assert t.blackout.active
        # Now delete the crossing bid (resolves cross)
        p = FakeDboProto()
        p.add_event(ut=3, txn=1, price=100.25, size=3, oid="3")
        # ts within recovery window
        t.translate(make_dbo_group(p, ts=2_000_000, group_seq=3))
        # Should NOT be in blackout anymore
        assert not t.blackout.active

    def test_persistent_cross_fires_snapshot_request(self):
        fired = []
        cb = lambda ts: fired.append(ts)
        t = Translator(tick_size=TICK, snapshot_request_callback=cb)
        t.translate(make_dbo_group(_add_event(100.00, 5, "1", "B"),
                                   ts=1_000_000, group_seq=0))
        t.translate(make_dbo_group(_add_event(100.25, 5, "2", "A"),
                                   ts=1_100_000, group_seq=1))
        # Trigger cross
        t.translate(make_dbo_group(_add_event(100.25, 3, "3", "B"),
                                   ts=1_200_000, group_seq=2))
        assert t.blackout.active
        # Drive time forward by >5ms with a no-op update (still crossed)
        empty = FakeDboProto()
        t.translate(make_dbo_group(empty,
                                   ts=1_200_000 + BLACKOUT_RECOVERY_NS + 1,
                                   group_seq=3))
        # Callback should have fired once
        assert len(fired) == 1


class TestBlackoutManagerUnit:
    def test_enter_idempotent(self):
        bm = BlackoutManager()
        bm.enter(100)
        bm.enter(200)
        assert bm.active
        assert bm.state.cross_count == 2
        assert bm.state.started_ts_ns == 100  # first cross ts

    def test_check_recovery_returns_true_only_when_uncrosses(self):
        bm = BlackoutManager()
        book = MinimalBook()
        # Empty book — no cross → returns True after enter
        bm.enter(100)
        cleared = bm.check_recovery(200, book)
        assert cleared
        assert not bm.active

    def test_should_request_snapshot_only_after_recovery_window(self):
        bm = BlackoutManager(recovery_ns=1000)
        bm.enter(100)
        # 500ns later — still inside window
        assert not bm.should_request_snapshot(600)
        # 1100ns later — past window → fires
        assert bm.should_request_snapshot(1200)
        # Subsequent call returns False (idempotent within blackout cycle)
        assert not bm.should_request_snapshot(2000)
