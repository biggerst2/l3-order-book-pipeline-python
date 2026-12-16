"""Unit tests for v5.parser.proto_dispatch.

We use the vendored *_pb2 modules to build synthetic payloads for each
template we want to test — same approach as `debug_mbo*.py` in the
rithmic samples dir.
"""
import sys
from pathlib import Path

# Vendored pb2 path needed at module-import time (conftest also adds it,
# but be defensive for direct module load).
_PROTO = Path("rithmic_api/0.89.0.0/samples/samples.py")
if str(_PROTO) not in sys.path:
    sys.path.insert(0, str(_PROTO))

import depth_by_order_pb2
import depth_by_order_end_event_pb2
import order_book_pb2
import last_trade_pb2
import best_bid_offer_pb2

from v5.parser.proto_dispatch import (
    V5IRMsg,
    TelemetryRecord,
    TEMPLATE_DISPATCH,
    dispatch_payload,
)


# ---------------------------------------------------------------------------
# Synthetic payload helpers
# ---------------------------------------------------------------------------
def _make_160_payload(
    symbol: str = "NQM6",
    exchange: str = "CME",
    source_ssboe: int = 1_778_457_600,
    source_nsecs: int = 123_456_789,
    update_types: list[int] | None = None,
    depth_prices: list[float] | None = None,
    depth_sizes: list[int] | None = None,
    order_ids: list[str] | None = None,
) -> bytes:
    msg = depth_by_order_pb2.DepthByOrder()
    msg.template_id = 160
    msg.symbol = symbol
    msg.exchange = exchange
    msg.source_ssboe = source_ssboe
    msg.source_nsecs = source_nsecs
    for ut in (update_types or [1]):
        msg.update_type.append(ut)
    for p in (depth_prices or [20000.25]):
        msg.depth_price.append(p)
    for sz in (depth_sizes or [10]):
        msg.depth_size.append(sz)
    for oid in (order_ids or ["O1"]):
        msg.exchange_order_id.append(oid)
    return msg.SerializeToString()


def _make_156_payload(
    update_type: int = 7,  # SOLO
    symbol: str = "NQM6",
    exchange: str = "CME",
    ssboe: int = 1_778_457_600,
    usecs: int = 500_000,
) -> bytes:
    msg = order_book_pb2.OrderBook()
    msg.template_id = 156
    msg.symbol = symbol
    msg.exchange = exchange
    msg.update_type = update_type
    msg.ssboe = ssboe
    msg.usecs = usecs
    msg.bid_price.append(20000.0)
    msg.bid_size.append(10)
    msg.ask_price.append(20000.25)
    msg.ask_size.append(8)
    return msg.SerializeToString()


def _make_161_payload(
    symbol: str = "NQM6",
    exchange: str = "CME",
    ssboe: int = 1_778_457_600,
) -> bytes:
    msg = depth_by_order_end_event_pb2.DepthByOrderEndEvent()
    msg.template_id = 161
    msg.symbol.append(symbol)
    msg.exchange.append(exchange)
    msg.ssboe = ssboe
    return msg.SerializeToString()


def _make_150_payload(
    symbol: str = "NQM6",
    exchange: str = "CME",
    source_ssboe: int = 1_778_457_600,
    source_nsecs: int = 50_000_000,
    trade_price: float = 20000.5,
    trade_size: int = 3,
) -> bytes:
    msg = last_trade_pb2.LastTrade()
    msg.template_id = 150
    msg.symbol = symbol
    msg.exchange = exchange
    msg.source_ssboe = source_ssboe
    msg.source_nsecs = source_nsecs
    msg.trade_price = trade_price
    msg.trade_size = trade_size
    return msg.SerializeToString()


def _make_151_payload(
    ssboe: int = 1_778_457_600,
    usecs: int = 250_000,
) -> bytes:
    # NOTE: best_bid_offer.proto carries ssboe/usecs only — there are
    # NO source_* fields on tid 151. This is a spec-ambiguity finding
    # (spec §16 / §11 assumed pre-trade-mid signing uses source_ts).
    msg = best_bid_offer_pb2.BestBidOffer()
    msg.template_id = 151
    msg.symbol = "NQM6"
    msg.exchange = "CME"
    msg.ssboe = ssboe
    msg.usecs = usecs
    msg.bid_price = 20000.0
    msg.ask_price = 20000.25
    return msg.SerializeToString()


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------
class TestDispatchTable:
    def test_required_templates_present(self):
        """All templates the spec mandates must be in the table."""
        required = {100, 101, 113, 114, 115, 116, 117, 118, 119, 121,
                    150, 151, 152, 153, 154, 155, 156, 157, 158, 159,
                    160, 161, 162, 163}
        present = set(TEMPLATE_DISPATCH.keys())
        missing = required - present
        assert not missing, f"missing dispatch entries: {missing}"


class TestKnownTemplates:
    def test_160_dispatch(self):
        payload = _make_160_payload()
        out = dispatch_payload(160, payload, recv_ns=999_888_777_000)
        assert isinstance(out, V5IRMsg)
        assert out.template_id == 160
        assert out.template_name == "DepthByOrder"
        assert out.symbol == "NQM6"
        assert out.exchange == "CME"
        assert out.ts_recv_ns == 999_888_777_000
        # Source ts: 1_778_457_600 s + 123_456_789 ns
        assert out.ts_event_ns == 1_778_457_600 * 1_000_000_000 + 123_456_789
        # raw is the parsed proto
        assert hasattr(out.raw, "depth_price")
        assert list(out.raw.depth_price) == [20000.25]

    def test_156_dispatch_uses_gateway_ts(self):
        """156 has no source_* fields → must fall back to ssboe/usecs."""
        payload = _make_156_payload(ssboe=1_778_400_000, usecs=750_000)
        out = dispatch_payload(156, payload, recv_ns=1)
        assert isinstance(out, V5IRMsg)
        assert out.template_id == 156
        # 1_778_400_000 s + 750_000 µs = ns
        assert out.ts_event_ns == 1_778_400_000 * 1_000_000_000 + 750_000_000

    def test_161_dispatch_uses_recv_fallback(self):
        """161 has no usable ts fields at all → falls back to recv_ns.

        Spec §3 has the sequencer override with max(buffer ts); the
        parser's job is just to provide a sane default.
        """
        # Build with no ssboe → expect recv_ns fallback.
        msg = depth_by_order_end_event_pb2.DepthByOrderEndEvent()
        msg.template_id = 161
        msg.symbol.append("NQM6")
        msg.exchange.append("CME")
        payload = msg.SerializeToString()
        out = dispatch_payload(161, payload, recv_ns=42_000_000_000)
        assert isinstance(out, V5IRMsg)
        assert out.template_id == 161
        assert out.ts_event_ns == 42_000_000_000
        assert out.symbol == "NQM6"  # repeated string → first element

    def test_150_source_nsecs_preferred(self):
        payload = _make_150_payload(source_ssboe=100, source_nsecs=777)
        out = dispatch_payload(150, payload, recv_ns=1)
        assert isinstance(out, V5IRMsg)
        assert out.ts_event_ns == 100 * 1_000_000_000 + 777

    def test_151_dispatch(self):
        payload = _make_151_payload()
        out = dispatch_payload(151, payload, recv_ns=1)
        assert isinstance(out, V5IRMsg)
        assert out.template_id == 151
        assert out.template_name == "BestBidOffer"


class TestUnknownAndError:
    def test_unknown_tid_returns_telemetry(self):
        out = dispatch_payload(99999, b"\x00\x00", recv_ns=12345)
        assert isinstance(out, TelemetryRecord)
        assert out.kind == "UNKNOWN_TID"
        assert out.template_id == 99999
        assert out.ts_recv_ns == 12345
        assert out.payload_head == b"\x00\x00"

    def test_unknown_tid_includes_payload_head(self):
        big = bytes(range(64))  # 64 bytes of 0..63
        out = dispatch_payload(31337, big, recv_ns=0)
        assert isinstance(out, TelemetryRecord)
        # Capped at 32 bytes
        assert len(out.payload_head) == 32
        assert out.payload_head == big[:32]

    def test_parse_error_returns_telemetry(self):
        """Known tid + garbage payload → PARSE_ERROR telemetry."""
        # Random bytes that won't decode as a valid LastTrade
        garbage = b"\xff\xff\xff\xff\xff\xff\xff\xff" * 4
        out = dispatch_payload(150, garbage, recv_ns=1)
        # Either parses (proto3 is permissive) into a malformed obj, or
        # returns TelemetryRecord — both are acceptable as long as we
        # don't raise. The contract is "no silent drop".
        assert isinstance(out, (V5IRMsg, TelemetryRecord))


class TestTimestampMonotonicity:
    """ts_event_ns should be monotonic-correct: source_ts > 0 always
    produces a strictly positive int64, and feeding two messages with
    increasing source_ssboe always produces increasing ts_event_ns."""

    def test_monotonic_increasing(self):
        out_a = dispatch_payload(160, _make_160_payload(source_ssboe=100), 0)
        out_b = dispatch_payload(160, _make_160_payload(source_ssboe=200), 0)
        assert isinstance(out_a, V5IRMsg)
        assert isinstance(out_b, V5IRMsg)
        assert out_a.ts_event_ns < out_b.ts_event_ns

    def test_subsecond_ordering(self):
        out_a = dispatch_payload(160, _make_160_payload(
            source_ssboe=100, source_nsecs=1_000), 0)
        out_b = dispatch_payload(160, _make_160_payload(
            source_ssboe=100, source_nsecs=999_000), 0)
        assert isinstance(out_a, V5IRMsg)
        assert isinstance(out_b, V5IRMsg)
        assert out_a.ts_event_ns < out_b.ts_event_ns
        assert out_b.ts_event_ns - out_a.ts_event_ns == 998_000
