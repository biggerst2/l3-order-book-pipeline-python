"""Delete path: orders removed, empty levels dropped, BBO updated."""
import pytest
from v5.book import L3Book


def test_delete_single_order_drops_level():
    b = L3Book()
    b.add(1, "B", 21000, 5)
    b.delete(1)
    assert not b.has(1)
    assert b.best_bid_ticks() is None
    assert b.is_empty()


def test_delete_one_of_two_orders_keeps_level():
    b = L3Book()
    b.add(1, "B", 21000, 5)
    b.add(2, "B", 21000, 7)
    b.delete(1)
    assert b.has(2)
    assert b.best_bid_ticks() == 21000


def test_delete_best_bid_falls_back_to_next():
    b = L3Book()
    b.add(1, "B", 21000, 5)
    b.add(2, "B", 21001, 7)
    b.add(3, "B", 20999, 9)
    assert b.best_bid_ticks() == 21001
    b.delete(2)
    assert b.best_bid_ticks() == 21000
    b.delete(1)
    assert b.best_bid_ticks() == 20999
    b.delete(3)
    assert b.best_bid_ticks() is None


def test_delete_best_ask_falls_back_to_next():
    b = L3Book()
    b.add(1, "A", 21010, 5)
    b.add(2, "A", 21005, 7)
    b.add(3, "A", 21015, 9)
    assert b.best_ask_ticks() == 21005
    b.delete(2)
    assert b.best_ask_ticks() == 21010
    b.delete(1)
    assert b.best_ask_ticks() == 21015
    b.delete(3)
    assert b.best_ask_ticks() is None


def test_delete_unknown_oid_raises_keyerror():
    """Chunk-2 MinimalBook contract: delete() on unknown raises KeyError."""
    b = L3Book()
    with pytest.raises(KeyError):
        b.delete(99)


def test_delete_then_re_add_same_oid_succeeds():
    b = L3Book()
    b.add(1, "B", 21000, 5)
    b.delete(1)
    b.add(1, "B", 21000, 5)
    assert b.has(1)


def test_clear_resets_everything():
    b = L3Book()
    b.add(1, "B", 21000, 5)
    b.add(2, "A", 21010, 7)
    b.clear()
    assert b.is_empty()
    assert b.best_bid_ticks() is None
    assert b.best_ask_ticks() is None
    # And we can re-use the book
    b.add(1, "B", 21000, 5)
    assert b.best_bid_ticks() == 21000
