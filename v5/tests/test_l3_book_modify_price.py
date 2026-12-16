"""modify_price: order moves between levels; BBO updates correctly."""
import pytest
from v5.book import L3Book


def test_modify_price_moves_order_between_levels():
    b = L3Book()
    b.add(1, "B", 21000, 5)
    b.modify_price(1, 21001)
    assert b.get_price_ticks(1) == 21001
    assert b.best_bid_ticks() == 21001


def test_modify_price_drops_empty_old_level():
    b = L3Book()
    b.add(1, "B", 21000, 5)
    b.add(2, "B", 21001, 7)
    b.modify_price(2, 21000)  # consolidate to 21000
    assert b.best_bid_ticks() == 21000
    top = b.top_n_levels("B", 5)
    assert len(top) == 1
    assert top[0] == (21000, 12, 2)


def test_modify_price_no_op_when_same_price():
    b = L3Book()
    b.add(1, "B", 21000, 5)
    b.modify_price(1, 21000)
    assert b.get_price_ticks(1) == 21000
    assert b.best_bid_ticks() == 21000


def test_modify_price_updates_best_when_moving_down_then_up():
    b = L3Book()
    b.add(1, "B", 21000, 5)
    b.add(2, "B", 20999, 7)
    # Move best DOWN
    b.modify_price(1, 20998)
    assert b.best_bid_ticks() == 20999
    # Move it back to the top
    b.modify_price(1, 21005)
    assert b.best_bid_ticks() == 21005


def test_modify_price_unknown_raises_keyerror():
    b = L3Book()
    with pytest.raises(KeyError):
        b.modify_price(99, 21000)


def test_modify_price_ask_side_moves_correctly():
    b = L3Book()
    b.add(1, "A", 21010, 5)
    b.add(2, "A", 21005, 7)
    assert b.best_ask_ticks() == 21005
    b.modify_price(2, 21020)  # 2 was the best; move it up
    assert b.best_ask_ticks() == 21010
