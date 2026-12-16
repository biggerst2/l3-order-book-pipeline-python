"""Translator tests for tid 160 — NEW, DELETE, CHANGE flows (spec §3, §16.1)."""
from v5.translator.rithmic_to_dbn import Translator
from v5.translator.mbo_msg import F_LAST, F_PUBLISHER_SPECIFIC
from v5.translator.trade_correlator import TradeRecord
from v5.tests._translator_helpers import (
    FakeDboProto, FakeLastTradeProto,
    make_dbo_group, make_trade_group,
)


# tick_size = 0.25 (NQ). Price 23456.75 → 93827 ticks.
TICK = 0.25


def _new_event(price, size, oid, side="B"):
    p = FakeDboProto()
    p.add_event(ut=1, txn=(1 if side == "B" else 2),
                price=price, size=size, oid=oid)
    return p


def _delete_event(price, size, oid, side="B"):
    p = FakeDboProto()
    p.add_event(ut=3, txn=(1 if side == "B" else 2),
                price=price, size=size, oid=oid)
    return p


def _change_size_event(price, size, oid, side="B"):
    p = FakeDboProto()
    p.add_event(ut=2, txn=(1 if side == "B" else 2),
                price=price, size=size, oid=oid,
                prev_flag=False)
    return p


def _change_price_event(prev_price, new_price, size, oid, side="B"):
    p = FakeDboProto()
    p.add_event(ut=2, txn=(1 if side == "B" else 2),
                price=new_price, size=size, oid=oid,
                prev_price=prev_price, prev_flag=True)
    return p


class TestNewToAdd:
    def test_single_new_emits_one_add(self):
        t = Translator(tick_size=TICK)
        proto = _new_event(price=23456.75, size=3, oid="A1", side="B")
        out = t.translate(make_dbo_group(proto, ts=1_000_000))
        assert len(out) == 1
        m = out[0]
        assert m.action == "A"
        assert m.side == "B"
        assert m.size == 3
        assert m.price_ticks == 93827  # 23456.75 / 0.25
        # "A1" is not int-parsable → FNV hash; just assert non-zero.
        assert m.order_id != 0
        assert (m.flags & F_LAST) != 0

    def test_book_updated_with_add(self):
        t = Translator(tick_size=TICK)
        proto = _new_event(price=100.0, size=5, oid="42", side="A")
        t.translate(make_dbo_group(proto, ts=1_000_000))
        # Order_id 42 should be in the book
        assert t.book.has(42)
        assert t.book.get_size(42) == 5
        assert t.book.get_side(42) == "A"

    def test_price_to_ticks_conversion(self):
        t = Translator(tick_size=0.25)
        # Various NQ-like prices
        cases = [(23000.00, 92000), (23000.25, 92001),
                 (23000.50, 92002), (23000.75, 92003)]
        for i, (price, expected_ticks) in enumerate(cases):
            proto = _new_event(price=price, size=1, oid=str(1000 + i),
                               side="B")
            out = t.translate(make_dbo_group(proto, ts=i,
                                             group_seq=i))
            assert out[0].price_ticks == expected_ticks, \
                f"price {price} → {out[0].price_ticks}, want {expected_ticks}"


class TestDeleteToCancel:
    def test_delete_uncorrelated_emits_cancel(self):
        """A 160 DELETE with NO matching trade in the ring → 'C'."""
        t = Translator(tick_size=TICK)
        # First add the order
        t.translate(make_dbo_group(_new_event(100.0, 5, "1", "B"),
                                   ts=1_000_000, group_seq=0))
        # Now delete it
        out = t.translate(make_dbo_group(_delete_event(100.0, 5, "1", "B"),
                                         ts=2_000_000, group_seq=1))
        assert len(out) == 1
        assert out[0].action == "C"
        assert out[0].side == "B"
        assert out[0].order_id == 1
        assert out[0].size == 0  # Cancel always size=0
        assert not t.book.has(1)


class TestDeleteToFill:
    def test_delete_with_recent_trade_emits_fill(self):
        """Trade 1µs before DELETE at same price+opposite side → 'F'."""
        t = Translator(tick_size=TICK)
        # Add resting bid
        t.translate(make_dbo_group(_new_event(100.0, 5, "1", "B"),
                                   ts=1_000_000, group_seq=0))
        # Sell aggressor trade at the bid price
        trade = FakeLastTradeProto(
            trade_price=100.0, trade_size=5, aggressor=2,  # SELL
            exchange_order_id="1",
        )
        t.translate(make_trade_group(trade, ts=2_000_000, group_seq=1))
        # Now 160 DELETE for order 1 (resting bid, side='B')
        out = t.translate(make_dbo_group(_delete_event(100.0, 5, "1", "B"),
                                         ts=2_000_001, group_seq=2))
        # Should emit 'F' not 'C' — resting bid taken by SELL aggressor
        # so we filter the 'T' from the trade group output too.
        # Find the DBO-emitted record (the trade-group emits 'T')
        assert len(out) == 1
        assert out[0].action == "F"
        assert out[0].side == "B"
        assert out[0].size == 5
        assert out[0].price_ticks == 400  # 100.0/0.25
        assert not t.book.has(1)


class TestChangeSizeOnly:
    def test_change_size_increase_emits_modify(self):
        t = Translator(tick_size=TICK)
        t.translate(make_dbo_group(_new_event(100.0, 5, "1", "B"),
                                   ts=1_000_000, group_seq=0))
        out = t.translate(make_dbo_group(_change_size_event(100.0, 10, "1", "B"),
                                         ts=2_000_000, group_seq=1))
        assert len(out) == 1
        assert out[0].action == "M"
        assert out[0].size == 10
        assert t.book.get_size(1) == 10

    def test_change_size_decrease_no_trade_emits_modify(self):
        t = Translator(tick_size=TICK)
        t.translate(make_dbo_group(_new_event(100.0, 10, "1", "B"),
                                   ts=1_000_000, group_seq=0))
        out = t.translate(make_dbo_group(_change_size_event(100.0, 7, "1", "B"),
                                         ts=2_000_000, group_seq=1))
        # Decrease without correlated trade = pure cancellation reduction
        assert len(out) == 1
        assert out[0].action == "M"
        assert out[0].size == 7

    def test_change_size_decrease_with_trade_emits_fill(self):
        t = Translator(tick_size=TICK)
        t.translate(make_dbo_group(_new_event(100.0, 10, "1", "B"),
                                   ts=1_000_000, group_seq=0))
        # Sell aggressor trade at the bid price (size 3 = partial fill)
        trade = FakeLastTradeProto(trade_price=100.0, trade_size=3,
                                   aggressor=2)
        t.translate(make_trade_group(trade, ts=2_000_000, group_seq=1))
        out = t.translate(make_dbo_group(_change_size_event(100.0, 7, "1", "B"),
                                         ts=2_000_001, group_seq=2))
        assert len(out) == 1
        assert out[0].action == "F"
        assert out[0].size == 3  # the size_delta = 10-7
        assert t.book.get_size(1) == 7


class TestChangePrice:
    def test_change_price_emits_cancel_then_add(self):
        t = Translator(tick_size=TICK)
        t.translate(make_dbo_group(_new_event(100.0, 5, "1", "B"),
                                   ts=1_000_000, group_seq=0))
        out = t.translate(make_dbo_group(
            _change_price_event(prev_price=100.0, new_price=100.25,
                                size=5, oid="1", side="B"),
            ts=2_000_000, group_seq=1))
        assert len(out) == 2
        c, a = out
        assert c.action == "C"
        assert c.price_ticks == 400  # 100.0 / 0.25
        assert c.order_id == 1
        assert a.action == "A"
        assert a.price_ticks == 401  # 100.25 / 0.25
        assert a.order_id == 1
        # Both same order_id preserved per spec
        assert c.order_id == a.order_id
        # F_LAST on second only
        assert (a.flags & F_LAST) != 0
        assert (c.flags & F_LAST) == 0
        # Book moved
        assert t.book.has(1)
        assert t.book.get_price_ticks(1) == 401


class TestIntraSeqContinuity:
    def test_intra_seq_dense_within_group(self):
        """N events in a single 160 batch → seqs are consecutive integers."""
        from v5.sequencer.intra_seq import INTRA_SEQ_STRIDE
        t = Translator(tick_size=TICK)
        proto = FakeDboProto()
        for i in range(5):
            proto.add_event(ut=1, txn=1, price=100.0 + i * 0.25,
                            size=1, oid=str(100 + i))
        out = t.translate(make_dbo_group(proto, ts=1_000_000, group_seq=3))
        assert len(out) == 5
        # intra_seq = group_seq * STRIDE + i  for i in 0..4
        seqs = [m.intra_seq for m in out]
        assert seqs == [3 * INTRA_SEQ_STRIDE + i for i in range(5)]

    def test_intra_seq_continuous_across_change_price_pair(self):
        """A price-change emits 2 records — both should consume the
        intra_seq counter."""
        from v5.sequencer.intra_seq import INTRA_SEQ_STRIDE
        t = Translator(tick_size=TICK)
        t.translate(make_dbo_group(_new_event(100.0, 5, "1", "B"),
                                   ts=1_000_000, group_seq=0))
        out = t.translate(make_dbo_group(
            _change_price_event(prev_price=100.0, new_price=100.25,
                                size=5, oid="1", side="B"),
            ts=2_000_000, group_seq=1))
        # Both records have group_seq=1, indices 0 and 1
        assert out[0].intra_seq == INTRA_SEQ_STRIDE + 0
        assert out[1].intra_seq == INTRA_SEQ_STRIDE + 1


class TestFLastFlag:
    def test_only_final_record_has_f_last(self):
        """3-event batch: only last gets F_LAST."""
        t = Translator(tick_size=TICK)
        proto = FakeDboProto()
        for i in range(3):
            proto.add_event(ut=1, txn=1, price=100.0 + i * 0.25,
                            size=1, oid=str(100 + i))
        out = t.translate(make_dbo_group(proto, ts=1_000_000))
        assert len(out) == 3
        for i, m in enumerate(out):
            if i == len(out) - 1:
                assert (m.flags & F_LAST) != 0, f"last record missing F_LAST"
            else:
                assert (m.flags & F_LAST) == 0, f"non-last record {i} has F_LAST"


class TestEmptyBatchNoOutput:
    def test_empty_dbo_no_records(self):
        """An UpdateGroup whose member has zero events emits nothing."""
        t = Translator(tick_size=TICK)
        empty = FakeDboProto()  # no add_event calls
        out = t.translate(make_dbo_group(empty, ts=1_000_000))
        assert out == []
