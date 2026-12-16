"""top_n_levels: aggregation for tier-2 reconciliation."""
import pytest
from v5.book import L3Book


def _book_with_layers():
    b = L3Book()
    # Bid ladder
    b.add(1, "B", 21000, 5)
    b.add(2, "B", 21000, 3)   # second order at best bid
    b.add(3, "B", 20999, 7)
    b.add(4, "B", 20998, 11)
    # Ask ladder
    b.add(10, "A", 21005, 4)
    b.add(11, "A", 21005, 6)
    b.add(12, "A", 21006, 9)
    b.add(13, "A", 21008, 2)
    return b


def test_top_3_bids_descending():
    b = _book_with_layers()
    top = b.top_n_levels("B", 3)
    assert top == [
        (21000, 8, 2),   # best bid: 5+3, 2 orders
        (20999, 7, 1),
        (20998, 11, 1),
    ]


def test_top_3_asks_ascending():
    b = _book_with_layers()
    top = b.top_n_levels("A", 3)
    assert top == [
        (21005, 10, 2),
        (21006, 9, 1),
        (21008, 2, 1),
    ]


def test_top_n_larger_than_book_returns_all():
    b = _book_with_layers()
    top = b.top_n_levels("B", 100)
    assert len(top) == 3   # only 3 distinct bid prices


def test_top_n_empty_side_returns_empty():
    b = L3Book()
    b.add(1, "B", 21000, 5)
    assert b.top_n_levels("A", 5) == []


def test_top_n_invalid_side_raises():
    b = L3Book()
    with pytest.raises(ValueError):
        b.top_n_levels("X", 5)


def test_top_n_zero_returns_empty():
    b = _book_with_layers()
    assert b.top_n_levels("B", 0) == []
    assert b.top_n_levels("A", 0) == []
