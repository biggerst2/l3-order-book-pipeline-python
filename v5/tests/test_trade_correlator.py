"""Trade correlator ring buffer tests (spec §16.1)."""
import pytest

from v5.translator.trade_correlator import (
    TradeCorrelator, TradeRecord, DEFAULT_WINDOW_NS,
)


def _mk(ts_ns: int, price: int = 12345, agg: str = "B",
        resting: str = "A", size: int = 1, oid: int = 0) -> TradeRecord:
    return TradeRecord(
        ts_ns=ts_ns, price_ticks=price,
        aggressor_side=agg, resting_side=resting,
        size=size, resting_order_id=oid,
    )


class TestRegisterLookupConsume:
    def test_register_then_lookup_hit(self):
        tc = TradeCorrelator()
        r = _mk(1_000_000, price=100, resting="A", size=5)
        tc.register(r)
        hit = tc.lookup(ts_ns=1_000_500, price_ticks=100, resting_side="A")
        assert hit is r

    def test_lookup_miss_wrong_price(self):
        tc = TradeCorrelator()
        tc.register(_mk(1_000_000, price=100, resting="A"))
        assert tc.lookup(1_000_000, price_ticks=101,
                         resting_side="A") is None

    def test_lookup_miss_wrong_side(self):
        tc = TradeCorrelator()
        tc.register(_mk(1_000_000, price=100, resting="A"))
        assert tc.lookup(1_000_000, price_ticks=100,
                         resting_side="B") is None

    def test_lookup_outside_window(self):
        tc = TradeCorrelator(window_ns=5_000_000)  # 5ms
        tc.register(_mk(1_000_000, price=100, resting="A"))
        # 6ms after
        assert tc.lookup(7_000_000, price_ticks=100,
                         resting_side="A") is None

    def test_consume_partial_keeps_record(self):
        tc = TradeCorrelator()
        r = _mk(1_000_000, price=100, resting="A", size=5)
        tc.register(r)
        tc.consume(r, 2)
        # Should still be findable
        hit = tc.lookup(1_000_500, price_ticks=100, resting_side="A")
        assert hit is r
        assert hit.remaining == 3

    def test_consume_full_evicts(self):
        tc = TradeCorrelator()
        r = _mk(1_000_000, price=100, resting="A", size=5)
        tc.register(r)
        tc.consume(r, 5)
        # Fully consumed → no longer findable
        assert tc.lookup(1_000_500, price_ticks=100,
                         resting_side="A") is None
        assert len(tc) == 0

    def test_consume_overfill_evicts(self):
        tc = TradeCorrelator()
        r = _mk(1_000_000, price=100, resting="A", size=5)
        tc.register(r)
        tc.consume(r, 10)
        assert tc.lookup(1_000_500, price_ticks=100,
                         resting_side="A") is None


class TestRingEviction:
    def test_eviction_on_register_drops_old(self):
        tc = TradeCorrelator(window_ns=5_000_000)
        tc.register(_mk(1_000_000, price=100, resting="A"))
        assert len(tc) == 1
        # Register 6ms later → old one evicted
        tc.register(_mk(7_000_000, price=200, resting="B"))
        assert len(tc) == 1
        assert tc._ring[0].price_ticks == 200

    def test_eviction_is_insertion_order_not_clock(self):
        """Eviction reference is the INSERTED record's ts, not wall."""
        tc = TradeCorrelator(window_ns=5_000_000)
        for i in range(5):
            tc.register(_mk(i * 1_000_000, price=100 + i, resting="A"))
        assert len(tc) == 5
        # Insert one at t=20ms → all <15ms entries (i=0,1,2,3,4 with
        # ts 0,1,2,3,4ms) — but i=4 is at 4ms (which is < 20-5=15ms),
        # so ALL are evicted, leaving just the new one.
        tc.register(_mk(20_000_000, price=999, resting="A"))
        assert len(tc) == 1

    def test_evict_older_than_returns_count(self):
        tc = TradeCorrelator(window_ns=5_000_000)
        for i in range(3):
            tc.register(_mk(i * 1_000_000, price=100 + i, resting="A"))
        # Evict relative to t=20ms (so cutoff = 15ms)
        n = tc.evict_older_than(20_000_000)
        assert n == 3
        assert len(tc) == 0


class TestFifoOnMultipleMatches:
    def test_oldest_match_returned_first(self):
        tc = TradeCorrelator()
        r1 = _mk(1_000_000, price=100, resting="A", size=2)
        r2 = _mk(1_500_000, price=100, resting="A", size=3)
        tc.register(r1)
        tc.register(r2)
        hit = tc.lookup(2_000_000, price_ticks=100, resting_side="A")
        assert hit is r1  # FIFO


class TestWindowConfig:
    def test_window_zero_rejected(self):
        with pytest.raises(ValueError):
            TradeCorrelator(window_ns=0)

    def test_custom_window_lookup_argument(self):
        tc = TradeCorrelator(window_ns=10_000_000)
        tc.register(_mk(1_000_000, price=100, resting="A"))
        # Look up with tighter explicit window — outside it
        assert tc.lookup(2_000_000, price_ticks=100,
                         resting_side="A",
                         within_window_ns=500_000) is None
        # Inside it
        hit = tc.lookup(1_200_000, price_ticks=100,
                        resting_side="A",
                        within_window_ns=500_000)
        assert hit is not None
