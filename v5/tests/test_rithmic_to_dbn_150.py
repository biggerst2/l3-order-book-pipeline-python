"""Translator tests for tid 150 LastTrade (spec §16)."""
from v5.translator.rithmic_to_dbn import Translator
from v5.translator.mbo_msg import F_LAST
from v5.tests._translator_helpers import (
    FakeLastTradeProto, make_trade_group, FixedBboRing, NullBboRing,
)


TICK = 0.25


class TestExplicitAggressor:
    def test_buy_aggressor_emits_t_side_b(self):
        t = Translator(tick_size=TICK)
        proto = FakeLastTradeProto(trade_price=100.0, trade_size=2,
                                   aggressor=1)  # BUY
        out = t.translate(make_trade_group(proto, ts=1_000_000))
        assert len(out) == 1
        assert out[0].action == "T"
        assert out[0].side == "B"
        assert out[0].size == 2
        assert out[0].price_ticks == 400
        assert (out[0].flags & F_LAST) != 0

    def test_sell_aggressor_emits_t_side_a(self):
        t = Translator(tick_size=TICK)
        proto = FakeLastTradeProto(trade_price=100.0, trade_size=4,
                                   aggressor=2)  # SELL
        out = t.translate(make_trade_group(proto, ts=1_000_000))
        assert out[0].side == "A"

    def test_trade_registered_in_correlator(self):
        t = Translator(tick_size=TICK)
        proto = FakeLastTradeProto(trade_price=100.0, trade_size=5,
                                   aggressor=1)  # BUY → resting='A'
        t.translate(make_trade_group(proto, ts=1_000_000))
        # Should be looking up resting_side='A' (BUY aggressor took ask)
        hit = t.trade_correlator.lookup(
            ts_ns=1_000_500, price_ticks=400, resting_side="A")
        assert hit is not None
        assert hit.size == 5


class TestAggressorFallback:
    """Spec §16 aggressor-inference fallback when `aggressor` field absent."""

    def test_inference_at_or_above_ask_buy(self):
        """No aggressor + price >= ask → BUY (+1, side='B')."""
        bbo = FixedBboRing(bid_ticks=399, ask_ticks=400)
        t = Translator(tick_size=TICK, bbo_ring=bbo)
        proto = FakeLastTradeProto(trade_price=100.0, trade_size=1,
                                   aggressor=0)  # MISSING
        # 100.0 → 400 ticks; ask=400 → >=ask → BUY
        out = t.translate(make_trade_group(proto, ts=1_000_000))
        assert out[0].side == "B"

    def test_inference_at_or_below_bid_sell(self):
        bbo = FixedBboRing(bid_ticks=400, ask_ticks=401)
        t = Translator(tick_size=TICK, bbo_ring=bbo)
        proto = FakeLastTradeProto(trade_price=100.0, trade_size=1,
                                   aggressor=0)
        # 100.0 → 400 ticks; bid=400 → <=bid → SELL
        out = t.translate(make_trade_group(proto, ts=1_000_000))
        assert out[0].side == "A"

    def test_inference_inside_spread_ambiguous(self):
        """Strictly inside spread → side='N' (ambiguous)."""
        bbo = FixedBboRing(bid_ticks=399, ask_ticks=401)
        t = Translator(tick_size=TICK, bbo_ring=bbo)
        proto = FakeLastTradeProto(trade_price=100.0, trade_size=1,
                                   aggressor=0)
        # 100.0 → 400 — strictly inside (399, 401)
        out = t.translate(make_trade_group(proto, ts=1_000_000))
        assert out[0].side == "N"
        # And should NOT be registered with correlator
        assert len(t.trade_correlator) == 0
        # Telemetry should contain AMBIGUOUS_AGGRESSOR
        kinds = [tel.kind for tel in t.last_telemetry]
        assert "AMBIGUOUS_AGGRESSOR" in kinds

    def test_no_bbo_drops_from_ofi(self):
        """No aggressor AND no pre-trade BBO → side='N', telemetry."""
        t = Translator(tick_size=TICK, bbo_ring=NullBboRing())
        proto = FakeLastTradeProto(trade_price=100.0, trade_size=1,
                                   aggressor=0)
        out = t.translate(make_trade_group(proto, ts=1_000_000))
        assert out[0].side == "N"
        assert len(t.trade_correlator) == 0
        kinds = [tel.kind for tel in t.last_telemetry]
        assert "AGGRESSOR_UNKNOWN_DROPPED" in kinds


class TestSnapshotTradeIgnored:
    def test_is_snapshot_emits_nothing(self):
        t = Translator(tick_size=TICK)
        proto = FakeLastTradeProto(trade_price=100.0, trade_size=1,
                                   aggressor=1, is_snapshot=True)
        out = t.translate(make_trade_group(proto, ts=1_000_000))
        assert out == []
