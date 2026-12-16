"""would_cross: at-touch is NOT a cross; strict through opposite touch IS."""
from v5.book import L3Book


def _seed_book():
    b = L3Book()
    b.add(10, "B", 21000, 5)   # best bid
    b.add(11, "A", 21005, 5)   # best ask
    return b


def test_would_cross_bid_strictly_through_ask_is_cross():
    b = _seed_book()
    assert b.would_cross("B", 21005) is True   # at ask → cross (per chunk-2 contract)
    assert b.would_cross("B", 21006) is True   # above ask → cross


def test_would_cross_bid_below_ask_not_cross():
    b = _seed_book()
    assert b.would_cross("B", 21004) is False  # 1 tick below ask


def test_would_cross_ask_strictly_through_bid_is_cross():
    b = _seed_book()
    assert b.would_cross("A", 21000) is True   # at bid → cross
    assert b.would_cross("A", 20999) is True   # below bid → cross


def test_would_cross_ask_above_bid_not_cross():
    b = _seed_book()
    assert b.would_cross("A", 21001) is False


def test_would_cross_empty_book_never_cross():
    b = L3Book()
    assert b.would_cross("B", 21000) is False
    assert b.would_cross("A", 21000) is False


def test_would_cross_one_sided_book():
    b = L3Book()
    b.add(1, "B", 21000, 5)
    # Only bids — an ask price above bid does not cross
    assert b.would_cross("A", 21010) is False
    # An ask at the bid crosses
    assert b.would_cross("A", 21000) is True
    # New bids never cross when there's no ask
    assert b.would_cross("B", 99_999_999) is False
