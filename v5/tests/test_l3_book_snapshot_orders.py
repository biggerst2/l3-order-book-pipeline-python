"""snapshot_orders: deterministic ordering for reconciliation diffing."""
from v5.book import L3Book


def test_snapshot_orders_deterministic_order():
    # Insertion order randomized; output must be deterministic.
    b = L3Book()
    b.add(3, "B", 21000, 5)
    b.add(1, "A", 21010, 7)
    b.add(2, "B", 21001, 9)
    b.add(4, "A", 21005, 3)
    b.add(5, "B", 21000, 1)

    out = b.snapshot_orders()
    # Expected order: asks first by ascending price; bids next by ascending price;
    # within a price, ascending order_id.
    expected = [
        (4, "A", 21005, 3),
        (1, "A", 21010, 7),
        (3, "B", 21000, 5),
        (5, "B", 21000, 1),
        (2, "B", 21001, 9),
    ]
    assert out == expected


def test_snapshot_orders_repeated_calls_identical():
    b = L3Book()
    for oid in [9, 3, 7, 1, 5]:
        b.add(oid, "B", 21000 + oid, oid)
    a = b.snapshot_orders()
    c = b.snapshot_orders()
    assert a == c


def test_snapshot_orders_empty_book_returns_empty_list():
    b = L3Book()
    assert b.snapshot_orders() == []


def test_snapshot_orders_returns_tuples_per_protocol():
    """Protocol signature returns list[tuple[int, str, int, int]]."""
    b = L3Book()
    b.add(1, "B", 21000, 5)
    out = b.snapshot_orders()
    assert isinstance(out, list)
    assert isinstance(out[0], tuple)
    assert len(out[0]) == 4
