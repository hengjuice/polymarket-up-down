import math

from crypto_binaries.marketdata.book import BookStore, L2Book
from crypto_binaries.core.events import BookEvent


def _row(action, side="", price=math.nan, size=0.0, best_bid=math.nan, best_ask=math.nan):
    return BookEvent(market="m", asset_id="a", ts_exch_ns=1, ts_recv_ns=2, action=action, side=side,
                     price=price, size=size, best_bid=best_bid, best_ask=best_ask)


def test_l2_book_set_and_remove():
    book = L2Book()
    book.set("bid", 0.40, 10)
    book.set("bid", 0.42, 5)
    book.set("ask", 0.45, 7)
    assert (book.best_bid(), book.best_ask()) == (0.42, 0.45)
    book.set("bid", 0.42, 0)
    assert book.best_bid() == 0.40
    assert math.isclose(book.mid(), 0.425)


def test_book_store_tracks_snapshot_and_deltas_and_flags_mismatch():
    store = BookStore()
    store(_row("clear"))
    store(_row("level", "bid", 0.25, 100))
    store(_row("level", "ask", 0.26, 50))
    store(_row("delta", "bid", 0.25, 80, best_bid=0.25, best_ask=0.26))
    assert store.checks == 2 and store.mismatches == 0

    store(_row("delta", "ask", 0.26, 0, best_bid=0.25, best_ask=0.27))  # we have no ask left
    assert store.mismatches == 1

    store(_row("clear"))
    assert store.books["a"].bids == {} and store.books["a"].asks == {}


def test_book_store_treats_zero_bid_and_unit_ask_as_empty_side():
    store = BookStore()
    store(_row("clear"))
    store(_row("delta", "bid", 0.99, 10, best_bid=0.99, best_ask=1.0))  # no asks: sentinel 1.0
    assert store.checks == 2 and store.mismatches == 0
    store(_row("delta", "ask", 0.995, 5, best_bid=0.99, best_ask=1.0))  # sentinel but we hold an ask
    assert store.mismatches == 1
