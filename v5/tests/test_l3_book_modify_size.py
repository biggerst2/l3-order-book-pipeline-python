"""modify_size: size changes; level membership and BBO unchanged."""
import pytest
from v5.book import L3Book


def test_modify_size_updates_size():
    b = L3Book()
    b.add(1, "B", 21000, 5)
    b.modify_size(1, 10)
    assert b.get_size(1) == 10


def test_modify_size_does_not_change_level():
    b = L3Book()
    b.add(1, "B", 21000, 5)
    b.add(2, "B", 21000, 7)
    pre_best = b.best_bid_ticks()
    b.modify_size(1, 1000)
    assert b.best_bid_ticks() == pre_best
    assert b.get_price_ticks(1) == 21000
    # Still both at this level (validated via top_n_levels)
    top = b.top_n_levels("B", 1)
    assert top == [(21000, 1007, 2)]


def test_modify_size_zero_raises():
    b = L3Book()
    b.add(1, "B", 21000, 5)
    with pytest.raises(ValueError):
        b.modify_size(1, 0)


def test_modify_size_unknown_raises_keyerror():
    b = L3Book()
    with pytest.raises(KeyError):
        b.modify_size(99, 5)
