"""Inject each violation type, verify detection.

We use direct internal-state manipulation to force violations the public
API would reject. Permissible because invariants.py is the safety net
catching upstream corruption (e.g. snapshot-reconciler bugs, race
between book and feed).
"""
from v5.book import L3Book, check_invariants
from v5.book.invariants import InvariantCode
from v5.book.l3_book import OrderState


def test_zero_size_order_detected():
    b = L3Book()
    b.add(1, "B", 21000, 5)
    # Forge zero size
    b._orders[1].size = 0
    vs = check_invariants(b)
    codes = [v.code for v in vs]
    assert InvariantCode.ZERO_SIZE_ORDER in codes
    v = next(v for v in vs if v.code == InvariantCode.ZERO_SIZE_ORDER)
    assert 1 in v.affected_order_ids


def test_empty_level_detected():
    b = L3Book()
    b.add(1, "B", 21000, 5)
    # Forge an empty level entry on the same price set (without removing the order
    # — so we don't trip cross-consistency for the empty side; instead use a
    # fresh price that has no order)
    b._bid_levels[20998] = set()
    vs = check_invariants(b)
    codes = [v.code for v in vs]
    assert InvariantCode.EMPTY_LEVEL in codes


def test_crossed_book_detected():
    b = L3Book()
    b.add(1, "B", 21010, 5)   # bid HIGHER than ask
    b.add(2, "A", 21005, 5)
    vs = check_invariants(b)
    codes = [v.code for v in vs]
    assert InvariantCode.CROSSED_BOOK in codes


def test_crossed_book_equal_prices_detected():
    """bid == ask is a locked book — counts as 'crossed' per spec §4 strict."""
    b = L3Book()
    b.add(1, "B", 21005, 5)
    b.add(2, "A", 21005, 5)
    vs = check_invariants(b)
    codes = [v.code for v in vs]
    assert InvariantCode.CROSSED_BOOK in codes


def test_not_crossed_when_one_side_empty():
    b = L3Book()
    b.add(1, "B", 21010, 5)
    # No asks — should NOT trip CROSSED_BOOK
    vs = check_invariants(b)
    codes = [v.code for v in vs]
    assert InvariantCode.CROSSED_BOOK not in codes


def test_cross_side_order_detected():
    """Same order_id in both bid and ask level sets."""
    b = L3Book()
    b.add(1, "B", 21000, 5)
    b.add(2, "A", 21010, 5)
    # Inject oid=1 into asks too (corruption)
    b._ask_levels[21010].add(1)
    vs = check_invariants(b)
    codes = [v.code for v in vs]
    assert InvariantCode.CROSS_SIDE_ORDER in codes
    v = next(v for v in vs if v.code == InvariantCode.CROSS_SIDE_ORDER)
    assert 1 in v.affected_order_ids


def test_cross_consistency_order_missing_from_level():
    """Order in primary dict but not in indexed levels."""
    b = L3Book()
    b.add(1, "B", 21000, 5)
    # Drop oid from the level set, leave it in orders → inconsistency
    b._bid_levels[21000].discard(1)
    vs = check_invariants(b)
    codes = [v.code for v in vs]
    assert InvariantCode.CROSS_CONSISTENCY in codes


def test_cross_consistency_orphan_in_level_set():
    """oid in level set but no matching entry in orders dict."""
    b = L3Book()
    b.add(1, "B", 21000, 5)
    # Inject phantom oid into a level
    b._bid_levels[21000].add(999)
    vs = check_invariants(b)
    codes = [v.code for v in vs]
    assert InvariantCode.CROSS_CONSISTENCY in codes
    v = next(v for v in vs if v.code == InvariantCode.CROSS_CONSISTENCY)
    assert 999 in v.affected_order_ids


def test_cross_consistency_side_mismatch():
    """Order.side='B' but only in ask_levels."""
    b = L3Book()
    b.add(1, "B", 21000, 5)
    # Force inconsistency: put OrderState into ask_levels at a different price
    b._bid_levels[21000].discard(1)
    if not b._bid_levels[21000]:
        del b._bid_levels[21000]
    b._ask_levels[21000] = {1}
    vs = check_invariants(b)
    codes = [v.code for v in vs]
    assert InvariantCode.CROSS_CONSISTENCY in codes


def test_multiple_violations_all_reported():
    b = L3Book()
    b.add(1, "B", 21000, 5)
    b.add(2, "A", 21010, 5)
    # Zero size
    b._orders[1].size = 0
    # Empty level
    b._bid_levels[20990] = set()
    vs = check_invariants(b)
    codes = {v.code for v in vs}
    assert InvariantCode.ZERO_SIZE_ORDER in codes
    assert InvariantCode.EMPTY_LEVEL in codes
