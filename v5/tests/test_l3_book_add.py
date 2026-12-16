"""Add path: insert orders, levels populated, BBO tracking, duplicate detection."""
import pytest
from v5.book import L3Book


def test_add_single_bid_updates_best_bid():
    b = L3Book()
    b.add(1, "B", 21000, 5)
    assert b.has(1)
    assert b.get_side(1) == "B"
    assert b.get_size(1) == 5
    assert b.get_price_ticks(1) == 21000
    assert b.best_bid_ticks() == 21000
    assert b.best_ask_ticks() is None


def test_add_single_ask_updates_best_ask():
    b = L3Book()
    b.add(2, "A", 21002, 3)
    assert b.best_ask_ticks() == 21002
    assert b.best_bid_ticks() is None


def test_add_multiple_bids_best_is_max():
    b = L3Book()
    b.add(1, "B", 21000, 5)
    b.add(2, "B", 21001, 7)
    b.add(3, "B", 20999, 9)
    assert b.best_bid_ticks() == 21001


def test_add_multiple_asks_best_is_min():
    b = L3Book()
    b.add(1, "A", 21010, 5)
    b.add(2, "A", 21005, 7)
    b.add(3, "A", 21015, 9)
    assert b.best_ask_ticks() == 21005


def test_add_duplicate_order_id_raises_keyerror():
    b = L3Book()
    b.add(1, "B", 21000, 5)
    with pytest.raises(KeyError):
        b.add(1, "B", 21000, 5)


def test_add_zero_size_raises_value_error():
    b = L3Book()
    with pytest.raises(ValueError):
        b.add(1, "B", 21000, 0)


def test_add_negative_size_raises_value_error():
    b = L3Book()
    with pytest.raises(ValueError):
        b.add(1, "B", 21000, -3)


def test_add_invalid_side_raises():
    b = L3Book()
    with pytest.raises(ValueError):
        b.add(1, "X", 21000, 5)


def test_add_many_orders_same_level():
    b = L3Book()
    for oid in range(10):
        b.add(oid, "B", 21000, oid + 1)
    assert b.order_count() == 10
    assert b.best_bid_ticks() == 21000
