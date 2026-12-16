"""L3Book must satisfy BookInterface Protocol from chunk-2."""
from v5.book import L3Book
from v5.translator.rithmic_to_dbn import BookInterface


def test_l3_book_satisfies_protocol_isinstance():
    """Runtime-checkable? Protocol w/o @runtime_checkable can't isinstance.
    Fall back to attribute/method presence + signature shape.
    """
    b = L3Book()
    # Each required Protocol method must exist and be callable
    required = [
        "get_side", "get_size", "get_price_ticks",
        "has", "is_empty",
        "add", "modify_size", "modify_price", "delete", "clear",
        "would_cross", "best_bid_ticks", "best_ask_ticks",
        "snapshot_orders",
    ]
    for name in required:
        assert hasattr(b, name), f"L3Book missing Protocol method: {name}"
        assert callable(getattr(b, name)), f"L3Book.{name} not callable"


def test_l3_book_drop_in_for_translator():
    """Construct a Translator with L3Book instead of MinimalBook."""
    from v5.translator.rithmic_to_dbn import Translator
    book = L3Book()
    t = Translator(tick_size=0.25, book=book)
    assert t.book is book
    # Basic interaction
    book.add(1, "B", 21000, 5)
    assert t.book.best_bid_ticks() == 21000
    assert t.book.would_cross("A", 21000) is True


def test_l3_book_get_unknown_order_returns_safe_defaults():
    b = L3Book()
    assert b.get_side(99) == "N"
    assert b.get_size(99) == 0
    assert b.get_price_ticks(99) == 0   # matches MinimalBook convention
    assert b.has(99) is False
