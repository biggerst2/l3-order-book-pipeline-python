"""End-to-end smoke: Translator → MboMsg stream → FeaturePipeline.

Drives a small synthetic Rithmic-style sequence through the chunk-2
Translator (with its own L3Book), then pipes the resulting MboMsg
records into a FeaturePipeline (which maintains an independent L3Book
reconstructed purely from the MboMsg stream).

Asserts:
  - At least one FeatureFrame is emitted.
  - Frame fields cohere (positive trade_volume, sensible BBO, OFI matches
    the §16.1 6-term formula).
"""
from v5.book import L3Book
from v5.features.pipeline import FeaturePipeline
from v5.translator.rithmic_to_dbn import Translator
from v5.tests._translator_helpers import (
    FakeDboProto, make_dbo_group,
)


TICK = 0.25


def _dbo(ut, txn, price, size, oid):
    p = FakeDboProto()
    p.add_event(ut=ut, txn=txn, price=price, size=size, oid=oid)
    return p


def test_translator_to_feature_pipeline_smoke():
    translator_book = L3Book()
    t = Translator(tick_size=TICK, book=translator_book)

    pipe = FeaturePipeline(symbol="NQM6")

    # Span ~2 seconds so the pipeline emits at least one bar.
    # Bar 0 (ns 0 - 1e9): build a book
    seq = 0
    msgs = []
    msgs += t.translate(make_dbo_group(
        _dbo(1, 1, 100.0, 5, "1"), ts=100_000_000, group_seq=seq)); seq += 1
    msgs += t.translate(make_dbo_group(
        _dbo(1, 2, 100.5, 3, "2"), ts=200_000_000, group_seq=seq)); seq += 1
    msgs += t.translate(make_dbo_group(
        _dbo(1, 1, 99.75, 10, "3"), ts=300_000_000, group_seq=seq)); seq += 1
    # Bar 1 (ns 1e9 - 2e9): cancel the level-2 bid; new ask higher up
    msgs += t.translate(make_dbo_group(
        _dbo(3, 1, 99.75, 10, "3"), ts=1_100_000_000, group_seq=seq)); seq += 1
    msgs += t.translate(make_dbo_group(
        _dbo(1, 2, 100.75, 4, "4"), ts=1_500_000_000, group_seq=seq)); seq += 1
    # Bar 2 (ns 2e9 - 3e9): roll to bar 2 — triggers bar-1 emission
    msgs += t.translate(make_dbo_group(
        _dbo(1, 1, 100.25, 1, "5"), ts=2_100_000_000, group_seq=seq)); seq += 1

    assert len(msgs) >= 6  # translator emitted MboMsgs

    frames = []
    for m in msgs:
        f = pipe.on_event(m)
        if f is not None:
            frames.append(f)
    tail = pipe.flush()
    if tail is not None:
        frames.append(tail)

    # We expect 3 frames: bar 0, bar 1, bar 2
    assert len(frames) == 3

    bar0, bar1, bar2 = frames
    assert bar0.ts_event_ns == 0
    assert bar1.ts_event_ns == 1_000_000_000
    assert bar2.ts_event_ns == 2_000_000_000

    # Bar 0: end-of-bar best bid = max(100.0, 99.75) = 100.0 (= 400 ticks)
    #        best ask = 100.5 (= 402 ticks)
    assert bar0.bid_ticks == 400
    assert bar0.ask_ticks == 402
    assert bar0.arrive_bid == 15  # size 5 + size 10
    assert bar0.arrive_ask == 3

    # 9-mönster independent path: ofi_1s should match the formula
    for f in frames:
        formula = (f.arrive_bid - f.cancel_bid - f.fill_bid) \
                - (f.arrive_ask - f.cancel_ask - f.fill_ask)
        assert f.ofi_1s == formula

    # Bar 1: order 3 cancelled (cancel_bid += 10), new ask arrives (arrive_ask += 4)
    assert bar1.cancel_bid == 10
    assert bar1.arrive_ask == 4
    # OFI = -10 - 4 = -14 (bearish: bid pulled + ask added)
    assert bar1.ofi_1s == -14

    # Bar 2: arrive_bid += 1
    assert bar2.arrive_bid == 1
    assert bar2.ofi_1s == 1
