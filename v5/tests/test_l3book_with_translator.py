"""Integration smoke test: Translator + L3Book (chunk-3) end-to-end.

Drives the chunk-2 Translator with the real L3Book in place of MinimalBook,
runs a small synthetic 160 NEW+DELETE sequence, and asserts:
  - Translator emits the expected MboMsg sequence
  - L3Book invariants remain healthy throughout
"""
from v5.book import L3Book, check_invariants
from v5.translator.rithmic_to_dbn import Translator
from v5.tests._translator_helpers import (
    FakeDboProto, make_dbo_group,
)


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


def test_translator_with_l3book_full_lifecycle():
    book = L3Book()
    t = Translator(tick_size=TICK, book=book)

    # NEW: bid 100.0 size 5 oid=1
    out1 = t.translate(make_dbo_group(_new_event(100.0, 5, "1", "B"),
                                      ts=1_000_000, group_seq=0))
    assert len(out1) == 1
    assert out1[0].action == "A"
    assert out1[0].side == "B"
    assert out1[0].size == 5
    assert out1[0].price_ticks == 400  # 100.0/0.25
    assert book.has(1)
    assert book.best_bid_ticks() == 400
    assert check_invariants(book) == []

    # NEW: ask 100.5 size 3 oid=2
    out2 = t.translate(make_dbo_group(_new_event(100.50, 3, "2", "A"),
                                      ts=2_000_000, group_seq=1))
    assert out2[0].action == "A"
    assert out2[0].side == "A"
    assert book.has(2)
    assert book.best_ask_ticks() == 402
    assert check_invariants(book) == []

    # NEW: another bid at same level
    out3 = t.translate(make_dbo_group(_new_event(100.0, 7, "3", "B"),
                                      ts=3_000_000, group_seq=2))
    assert out3[0].action == "A"
    assert book.has(3)
    # Top of book unchanged price, deeper size
    top = book.top_n_levels("B", 1)
    assert top == [(400, 12, 2)]
    assert check_invariants(book) == []

    # DELETE oid=1 (uncorrelated → 'C')
    out4 = t.translate(make_dbo_group(_delete_event(100.0, 5, "1", "B"),
                                      ts=4_000_000, group_seq=3))
    assert out4[0].action == "C"
    assert not book.has(1)
    # oid=3 still there, so best bid stays at 400
    assert book.best_bid_ticks() == 400
    assert check_invariants(book) == []

    # DELETE oid=3 — best bid gone
    out5 = t.translate(make_dbo_group(_delete_event(100.0, 7, "3", "B"),
                                      ts=5_000_000, group_seq=4))
    assert out5[0].action == "C"
    assert book.best_bid_ticks() is None
    assert check_invariants(book) == []

    # DELETE oid=2 — book empty
    out6 = t.translate(make_dbo_group(_delete_event(100.50, 3, "2", "A"),
                                      ts=6_000_000, group_seq=5))
    assert out6[0].action == "C"
    assert book.is_empty()
    assert book.best_bid_ticks() is None
    assert book.best_ask_ticks() is None
    assert check_invariants(book) == []


def test_translator_with_l3book_no_invariant_violations_under_load():
    """Stress: 100 NEW + 100 DELETE in alternating order."""
    book = L3Book()
    t = Translator(tick_size=TICK, book=book)

    seq = 0
    # Add 100 bids at varying prices
    for i in range(100):
        price = 100.0 + (i % 5) * 0.25
        out = t.translate(make_dbo_group(
            _new_event(price, i + 1, str(1000 + i), "B"),
            ts=(seq + 1) * 1_000_000, group_seq=seq,
        ))
        seq += 1
        assert out[0].action == "A"
        assert check_invariants(book) == []

    # Delete them in reverse order
    for i in reversed(range(100)):
        price = 100.0 + (i % 5) * 0.25
        out = t.translate(make_dbo_group(
            _delete_event(price, i + 1, str(1000 + i), "B"),
            ts=(seq + 1) * 1_000_000, group_seq=seq,
        ))
        seq += 1
        assert out[0].action == "C"
        assert check_invariants(book) == []

    assert book.is_empty()
