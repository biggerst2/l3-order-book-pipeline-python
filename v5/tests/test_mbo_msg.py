"""MboMsg dataclass + flag bitfield tests."""
import pytest

from v5.translator.mbo_msg import (
    MboMsg, with_flag,
    F_LAST, F_SNAPSHOT, F_CLEAR, F_PUBLISHER_SPECIFIC,
)


class TestFieldsAndImmutability:
    def test_all_fields_set(self):
        m = MboMsg(action='A', side='B', order_id=42,
                   price_ticks=12345, size=7,
                   ts_event_ns=1_000_000, ts_recv_ns=1_500_000,
                   intra_seq=99, flags=F_LAST)
        assert m.action == 'A'
        assert m.side == 'B'
        assert m.order_id == 42
        assert m.price_ticks == 12345
        assert m.size == 7
        assert m.ts_event_ns == 1_000_000
        assert m.ts_recv_ns == 1_500_000
        assert m.intra_seq == 99
        assert m.flags == F_LAST

    def test_frozen(self):
        m = MboMsg(action='C', side='A', order_id=1, price_ticks=0,
                   size=0, ts_event_ns=0, ts_recv_ns=0, intra_seq=0,
                   flags=0)
        with pytest.raises((AttributeError, Exception)):
            m.action = 'X'   # noqa


class TestFlagBitfield:
    def test_constants_are_powers_of_two(self):
        for f in (F_LAST, F_SNAPSHOT, F_CLEAR, F_PUBLISHER_SPECIFIC):
            assert f > 0
            assert (f & (f - 1)) == 0, f"{f} not a power of two"

    def test_constants_distinct(self):
        bits = {F_LAST, F_SNAPSHOT, F_CLEAR, F_PUBLISHER_SPECIFIC}
        assert len(bits) == 4

    def test_with_flag_or_in(self):
        m = MboMsg('A', 'B', 1, 100, 1, 0, 0, 0, flags=F_SNAPSHOT)
        m2 = with_flag(m, F_LAST)
        assert m2.flags == (F_SNAPSHOT | F_LAST)
        # Original unchanged
        assert m.flags == F_SNAPSHOT

    def test_with_flag_idempotent(self):
        m = MboMsg('A', 'B', 1, 100, 1, 0, 0, 0, flags=F_LAST)
        m2 = with_flag(m, F_LAST)
        assert m2.flags == F_LAST  # already set, no change

    def test_multi_flag_compose(self):
        m = MboMsg('R', 'N', 0, 0, 0, 0, 0, 0,
                   flags=F_SNAPSHOT | F_CLEAR | F_LAST)
        assert (m.flags & F_SNAPSHOT) != 0
        assert (m.flags & F_CLEAR) != 0
        assert (m.flags & F_LAST) != 0
        assert (m.flags & F_PUBLISHER_SPECIFIC) == 0
