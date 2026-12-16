"""Pipeline §16.1 cancel-size resolution.

Translator emits 'C' with size=0 per Databento DBN convention. §16.1
wants `cancel_bid` to count the ACTUAL cancelled contracts (so OFI has
meaningful magnitude). The pipeline resolves this by looking up the
size from the book BEFORE the deletion.

This test documents and gates that behavior so a future refactor cannot
silently regress to counting 0.
"""
from v5.features.pipeline import FeaturePipeline
from v5.tests._feature_helpers import mk_msg


def test_cancel_with_size_zero_resolves_to_book_size():
    pipe = FeaturePipeline(symbol="NQM6")
    # Add an order on bid with size 13
    pipe.on_event(mk_msg(action="A", side="B", size=13,
                         ts=10_000_000, order_id=42, price_ticks=100))
    # Cancel it with size=0 (Databento convention)
    pipe.on_event(mk_msg(action="C", side="B", size=0,
                         ts=20_000_000, order_id=42, price_ticks=100))

    frame = pipe.flush()
    assert frame is not None
    # cancel_bid MUST be 13, not 0 — resolution from book worked
    assert frame.cancel_bid == 13
    assert frame.arrive_bid == 13
    # OFI = (13 - 13 - 0) - 0 = 0 (perfectly net flat — arrival cancelled)
    assert frame.ofi_1s == 0


def test_cancel_unknown_order_falls_back_silently():
    pipe = FeaturePipeline(symbol="NQM6")
    # Cancel an order the book never saw — book lookup returns 0, fall
    # back to msg.size (also 0). No crash, cancel_bid stays 0.
    pipe.on_event(mk_msg(action="C", side="B", size=0,
                         ts=10_000_000, order_id=99, price_ticks=100))
    frame = pipe.flush()
    assert frame is not None
    assert frame.cancel_bid == 0
    assert frame.ofi_1s == 0


def test_fill_with_explicit_size_is_trusted():
    pipe = FeaturePipeline(symbol="NQM6")
    pipe.on_event(mk_msg(action="A", side="A", size=20,
                         ts=10_000_000, order_id=7, price_ticks=100))
    # Translator emits F with the actual fill_size already — trust it.
    pipe.on_event(mk_msg(action="F", side="A", size=8,
                         ts=20_000_000, order_id=7, price_ticks=100))
    frame = pipe.flush()
    assert frame is not None
    assert frame.fill_ask == 8  # trusted from msg, not resolved to 20
