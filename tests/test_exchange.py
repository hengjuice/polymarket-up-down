import pytest

from crypto_binaries.marketdata.book import BookStore
from crypto_binaries.core.bus import Bus
from crypto_binaries.core.events import BookEvent
from crypto_binaries.core.clock import SimLoop
from crypto_binaries.execution import BUY, MAKER, SELL, TAKER, FeeModel, SimExchange
from crypto_binaries.execution.orders import CANCELLED, FILLED, REJECTED, RESTING
from factories import S, book, items, meta, trade

MS = 1_000_000


def _setup(latency_ms=0.0, queue="conservative", fees=None):
    bus = Bus()
    loop = SimLoop(bus)
    books = BookStore()
    bus.subscribe(books, BookEvent)
    ex = SimExchange(bus, loop, books, latency_ms=latency_ms, queue=queue, fees=fees or FeeModel())
    return loop, ex


def _at(loop, ex, t_ns, *args, **kw):
    """Submit an order at simulated time t_ns; returns a list that will hold the order."""
    out = []
    loop.call_at(t_ns, lambda now: out.append(ex.submit(*args, **kw)))
    return out


def test_taker_walks_the_book_and_cancels_the_rest():
    loop, ex = _setup()
    placed = _at(loop, ex, 2 * S, "UP", BUY, 0.62, 200, TAKER)
    loop.run(items(
        meta(ts=0),
        book("UP", "ask", 0.60, 100, 1 * S), book("UP", "ask", 0.61, 50, 1 * S), book("UP", "ask", 0.65, 500, 1 * S),
        book("UP", "ask", 0.65, 500, 3 * S),
    ))
    (order,) = placed
    assert [(f.price, f.size) for f in ex.fills] == [(0.60, 100), (0.61, 50)]
    assert order.status == CANCELLED and order.filled == 150 and "immediate-or-cancel" in order.reason
    assert ex.fills[0].fee == pytest.approx(100 * 0.05 * 0.60 * 0.40)


def test_order_delay_means_matching_against_the_book_at_arrival():
    for latency, expect in ((0.0, FILLED), (150.0, CANCELLED)):
        loop, ex = _setup(latency_ms=latency)
        placed = _at(loop, ex, 2 * S, "UP", BUY, 0.60, 10, TAKER)
        loop.run(items(
            meta(ts=0),
            book("UP", "ask", 0.60, 100, 1 * S),
            book("UP", "ask", 0.60, 0, 2 * S + 100 * MS),  # gone 100 ms after the decision
            book("UP", "ask", 0.62, 100, 2 * S + 100 * MS),
            book("UP", "ask", 0.62, 100, 3 * S),
        ))
        assert placed[0].status == expect, latency


def test_taken_liquidity_is_not_taken_twice_until_the_level_updates():
    loop, ex = _setup()
    first = _at(loop, ex, 2 * S, "UP", BUY, 0.60, 80, TAKER)
    second = _at(loop, ex, 2 * S + 1, "UP", BUY, 0.60, 80, TAKER)
    third = _at(loop, ex, 4 * S, "UP", BUY, 0.60, 80, TAKER)
    loop.run(items(
        meta(ts=0),
        book("UP", "ask", 0.60, 100, 1 * S),
        book("UP", "ask", 0.60, 100, 3 * S),  # venue update replaces our consumption estimate
        book("UP", "ask", 0.60, 100, 5 * S),
    ))
    assert (first[0].filled, second[0].filled, third[0].filled) == (80, 20, 80)


def test_maker_fills_only_after_the_queue_ahead_trades():
    loop, ex = _setup()
    placed = _at(loop, ex, 2 * S, "UP", BUY, 0.55, 10, MAKER)
    loop.run(items(
        meta(ts=0),
        book("UP", "bid", 0.55, 100, 1 * S), book("UP", "ask", 0.60, 100, 1 * S),
        trade("UP", 0.55, 60, 3 * S),
        trade("UP", 0.55, 50, 4 * S),
        book("UP", "bid", 0.55, 0, 5 * S),
    ))
    (order,) = placed
    assert order.status == FILLED
    assert [(f.price, f.size, f.liquidity, f.fee, f.ts_ns) for f in ex.fills] == [(0.55, 10, MAKER, 0.0, 4 * S)]


def test_queue_modes_differ_on_unexplained_size_drops():
    results = {}
    for queue in ("conservative", "optimistic"):
        loop, ex = _setup(queue=queue)
        placed = _at(loop, ex, 2 * S, "UP", BUY, 0.55, 10, MAKER)
        loop.run(items(
            meta(ts=0),
            book("UP", "bid", 0.55, 100, 1 * S), book("UP", "ask", 0.60, 100, 1 * S),
            book("UP", "bid", 0.55, 150, 3 * S),  # 50 more join behind us
            book("UP", "bid", 0.55, 120, 4 * S),  # 30 cancel, nobody traded
            book("UP", "bid", 0.55, 120, 5 * S),
        ))
        results[queue] = placed[0].queue_ahead
    assert results == {"conservative": 100, "optimistic": 70}


def test_maker_fills_on_trade_through_or_when_the_other_side_moves_onto_it():
    loop, ex = _setup()
    a = _at(loop, ex, 2 * S, "UP", BUY, 0.55, 10, MAKER)
    b = _at(loop, ex, 2 * S, "DOWN", SELL, 0.45, 5, MAKER)
    loop.run(items(
        meta(ts=0),
        book("UP", "bid", 0.55, 100, 1 * S), book("UP", "ask", 0.60, 100, 1 * S),
        book("DOWN", "ask", 0.45, 100, 1 * S), book("DOWN", "bid", 0.40, 100, 1 * S),
        trade("UP", 0.54, 3, 3 * S),  # printed below our bid: we would have been hit first
        book("DOWN", "bid", 0.45, 20, 4 * S),  # a bid appears at our ask
        book("UP", "ask", 0.60, 100, 5 * S),
    ))
    assert (a[0].filled, a[0].status) == (3, RESTING)
    assert (b[0].filled, b[0].status) == (5, FILLED)


def test_post_only_reject_validation_cancel_and_window_end():
    loop, ex = _setup(latency_ms=100.0)
    crossing = _at(loop, ex, 2 * S, "UP", BUY, 0.60, 10, MAKER)
    invalid = _at(loop, ex, 2 * S, "UP", BUY, 1.20, 10, TAKER)
    cancelled = _at(loop, ex, 2 * S, "UP", BUY, 0.50, 10, MAKER)
    loop.call_at(3 * S, lambda now: ex.cancel(cancelled[0].id))
    expiring = _at(loop, ex, 2 * S, "UP", BUY, 0.45, 10, MAKER)  # below every print: never fills
    loop.run(items(
        meta(ts=0, end_ns=10 * S),
        book("UP", "bid", 0.50, 100, 1 * S), book("UP", "ask", 0.60, 100, 1 * S),
        trade("UP", 0.50, 500, 3 * S + 50 * MS),  # inside the cancel delay: still fills
        book("UP", "ask", 0.60, 100, 11 * S),
    ))
    assert crossing[0].status == REJECTED and "post-only" in crossing[0].reason
    assert invalid[0].status == REJECTED and "between 0 and 1" in invalid[0].reason
    assert cancelled[0].status == FILLED  # the trade beat the cancel
    assert expiring[0].status == CANCELLED and expiring[0].reason == "event window ended"
