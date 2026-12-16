"""Healthy book: check_invariants returns empty list."""
from v5.book import L3Book, check_invariants


def test_empty_book_no_violations():
    b = L3Book()
    assert check_invariants(b) == []


def test_one_sided_bid_only_no_violations():
    b = L3Book()
    b.add(1, "B", 21000, 5)
    assert check_invariants(b) == []


def test_one_sided_ask_only_no_violations():
    b = L3Book()
    b.add(1, "A", 21010, 5)
    assert check_invariants(b) == []


def test_two_sided_book_no_violations():
    b = L3Book()
    b.add(1, "B", 21000, 5)
    b.add(2, "B", 20999, 7)
    b.add(3, "A", 21005, 3)
    b.add(4, "A", 21010, 4)
    assert check_invariants(b) == []


def test_two_sided_book_after_modifies_still_healthy():
    b = L3Book()
    for oid in range(20):
        side = "B" if oid % 2 == 0 else "A"
        price = 21000 + (oid if side == "A" else -oid)
        b.add(oid, side, price, oid + 1)
    # Some mutations
    b.modify_size(0, 100)
    b.delete(2)
    b.modify_price(4, 21000 - 4 - 10)
    assert check_invariants(b) == []
