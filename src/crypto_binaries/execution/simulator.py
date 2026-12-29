"""Simulated Polymarket exchange: decides what an order would really have filled at.

Order delay
    An order decided at T reaches the exchange at T + ``latency_ms`` and is
    matched against the book **as it was at arrival**. Cancels take the same
    delay. If the price moves during the delay, the order gets the worse price
    or nothing.

Taker orders (immediate-or-cancel)
    Walk the opposite side of the book level by level up to the limit price,
    giving a real average price and partial fills. The recorded book does not
    know about our trades, so liquidity we take is marked as consumed until the
    venue next updates that price level; a second order cannot take it again.

Maker orders (post-only)
    Rejected if they would trade immediately. Otherwise they rest at their
    price behind ``queue_ahead`` shares, the size already at that level when
    the order arrived. Queue ahead shrinks:

    - when trades print at our price (exact: every print is recorded);
    - when the level shrinks below our queue (orders ahead must have left);
    - in ``optimistic`` mode, also by every size decrease not explained by a
      trade, as if all cancels came from ahead of us. ``conservative`` (the
      default) assumes cancels came from behind us. Running both brackets the
      truth.

    A resting order fills when trade volume at its price exceeds the queue
    ahead, when a trade prints through its price, or when the other side of
    the book moves onto its price. Open orders are cancelled when the event's
    window ends.

Limits: our orders never move the recorded market, and two of our own maker
orders at the same price both see the full trade volume (keep one per price).
"""

from __future__ import annotations

import itertools
from collections import defaultdict
from collections.abc import Callable

from crypto_binaries.marketdata.book import BookStore, L2Book
from crypto_binaries.core.bus import Bus
from crypto_binaries.core.events import BookEvent, MarketMeta, Trade
from crypto_binaries.core.clock import Clock
from crypto_binaries.execution.fees import FeeModel
from crypto_binaries.execution.orders import (
    BUY,
    CANCELLED,
    FILLED,
    MAKER,
    PENDING,
    REJECTED,
    RESTING,
    SELL,
    TAKER,
    Fill,
    Order,
)

QUEUE_MODES = ("conservative", "optimistic")
_EPS = 1e-9

LevelKey = tuple[str, str, float]  # (token, "bid" | "ask", price)


def _key(token: str, side: str, price: float) -> LevelKey:
    return token, side, round(price, 6)


class SimExchange:
    def __init__(
        self,
        bus: Bus,
        loop: Clock,
        books: BookStore,
        *,
        latency_ms: float = 150.0,
        queue: str = "conservative",
        fees: FeeModel | None = None,
    ) -> None:
        """``books`` must already be subscribed to the bus, so it updates before we read it."""
        if queue not in QUEUE_MODES:
            raise ValueError(f"queue must be one of {QUEUE_MODES}")
        if latency_ms < 0:
            raise ValueError("latency must be >= 0")
        self.loop = loop
        self.books = books
        self.latency_ns = int(latency_ms * 1_000_000)
        self.queue_mode = queue
        self.fees = fees or FeeModel()
        self.orders: dict[int, Order] = {}
        self.fills: list[Fill] = []
        self.meta_by_token: dict[str, MarketMeta] = {}
        self._resting: dict[str, list[Order]] = defaultdict(list)
        self._consumed: dict[LevelKey, float] = {}
        self._level_size: dict[LevelKey, float] = {}
        self._traded: dict[LevelKey, float] = defaultdict(float)
        self._listeners: list[Callable[[Fill], None]] = []
        self._done_listeners: list[Callable[[Order], None]] = []
        self._halted = ""
        self._ids = itertools.count(1)
        bus.subscribe(self._on_meta, MarketMeta)
        bus.subscribe(self._on_book, BookEvent)
        bus.subscribe(self._on_trade, Trade)

    # ------------------------------------------------------------------ API

    def on_fill(self, listener: Callable[[Fill], None]) -> None:
        self._listeners.append(listener)

    def on_done(self, listener: Callable[[Order], None]) -> None:
        """Call ``listener(order)`` once per order, when it is filled, cancelled or rejected."""
        self._done_listeners.append(listener)

    def halt(self, reason: str) -> None:
        """Turn away every new order. Orders already sent carry on."""
        self._halted = reason

    def close(self, reason: str) -> None:
        """Cancel everything still open, at once."""
        self.halt(reason)
        for order in self.open_orders():
            self._cancel(order, reason)

    def submit(self, token: str, side: str, price: float, size: float, kind: str, *, tag: str = "") -> Order:
        now = self.loop.now_ns
        meta = self.meta_by_token.get(token)
        order = Order(
            id=next(self._ids),
            token=token,
            slug=meta.slug if meta else "",
            side=side,
            price=price,
            size=size,
            kind=kind,
            created_ns=now,
            arrive_ns=now + self.latency_ns,
            tag=tag,
        )
        if self._halted:
            order.status, order.reason = REJECTED, self._halted
            return order  # not recorded: a halted strategy may keep trying
        self.orders[order.id] = order
        problem = self._validate(order)
        if problem:
            self._finish(order, REJECTED, problem)
            return order
        self.loop.call_at(order.arrive_ns, lambda t, o=order: self._arrive(o, t))
        return order

    def cancel(self, order_id: int) -> bool:
        order = self.orders.get(order_id)
        if order is None or order.done:
            return False
        at = self.loop.now_ns + self.latency_ns
        self.loop.call_at(at, lambda t, o=order: self._cancel(o, "cancelled by strategy"))
        return True

    def open_orders(self, token: str | None = None) -> list[Order]:
        return [o for o in self.orders.values() if not o.done and (token is None or o.token == token)]

    # ------------------------------------------------------------------ matching

    def _validate(self, order: Order) -> str:
        if order.side not in (BUY, SELL):
            return f"unknown side {order.side!r}"
        if order.kind not in (TAKER, MAKER):
            return f"unknown order kind {order.kind!r}"
        if not (0.0 < order.price < 1.0):
            return "price must be between 0 and 1"
        if order.size <= 0.0:
            return "size must be positive"
        return ""

    def _arrive(self, order: Order, now: int) -> None:
        if order.done:
            return
        book = self.books.books.get(order.token)
        if order.kind == TAKER:
            if book is not None:
                self._take(order, book, now)
            if not order.done:
                self._finish(
                    order,
                    CANCELLED,
                    "unfilled remainder (immediate-or-cancel)"
                    if order.filled > 0
                    else "nothing available at or better than the limit",
                )
            return
        best_opposite = (book.best_ask() if order.side == BUY else book.best_bid()) if book else float("nan")
        crosses = (order.side == BUY and best_opposite <= order.price + _EPS) or (
            order.side == SELL and best_opposite >= order.price - _EPS
        )
        if crosses:
            self._finish(order, REJECTED, "post-only order would trade immediately")
            return
        order.status = RESTING
        levels = (book.bids if order.side == BUY else book.asks) if book else {}
        order.queue_ahead = _size_at(levels, order.price)
        self._resting[order.token].append(order)

    def _take(self, order: Order, book: L2Book, now: int) -> None:
        if order.side == BUY:
            side = "ask"
            levels = sorted((p, s) for p, s in book.asks.items() if p <= order.price + _EPS)
        else:
            side = "bid"
            levels = sorted(((p, s) for p, s in book.bids.items() if p >= order.price - _EPS), reverse=True)
        for price, size in levels:
            key = _key(order.token, side, price)
            available = size - self._consumed.get(key, 0.0)
            if available <= _EPS:
                continue
            qty = min(available, order.remaining)
            self._consumed[key] = self._consumed.get(key, 0.0) + qty
            self._fill(order, price, qty, TAKER, now)
            if order.is_complete():
                break

    def _fill(self, order: Order, price: float, qty: float, liquidity: str, now: int) -> None:
        if qty <= _EPS:
            return
        meta = self.meta_by_token.get(order.token)
        fee = (
            self.fees.taker_fee(qty, price, meta)
            if liquidity == TAKER
            else self.fees.maker_fee(qty, price, meta)
        )
        order.filled += qty
        if order.is_complete():
            order.status = FILLED
        fill = Fill(
            order_id=order.id,
            token=order.token,
            slug=order.slug,
            side=order.side,
            price=price,
            size=qty,
            fee=fee,
            liquidity=liquidity,
            ts_ns=now,
            tag=order.tag,
        )
        self.fills.append(fill)
        for listener in self._listeners:
            listener(fill)
        if order.done:
            self._announce(order)

    def _finish(self, order: Order, status: str, reason: str) -> None:
        order.status, order.reason = status, reason
        self._announce(order)

    def _announce(self, order: Order) -> None:
        for listener in self._done_listeners:
            listener(order)

    def _cancel(self, order: Order, reason: str) -> None:
        if order.done:
            return
        self._finish(order, CANCELLED, reason)
        self._prune(order.token)

    def _prune(self, token: str) -> None:
        resting = self._resting.get(token)
        if resting:
            self._resting[token] = [o for o in resting if not o.done]

    # ------------------------------------------------------------------ market data

    def _on_meta(self, meta: MarketMeta) -> None:
        for token in (meta.up_token, meta.down_token):
            self.meta_by_token[token] = meta
        self.loop.call_at(meta.end_ns, lambda t, m=meta: self._close_market(m))

    def _close_market(self, meta: MarketMeta) -> None:
        for token in (meta.up_token, meta.down_token):
            for order in list(self._resting.get(token, ())):
                self._cancel(order, "event window ended")
            for order in self.open_orders(token):
                if order.status == PENDING and order.arrive_ns >= meta.end_ns:
                    self._cancel(order, "event window ended")

    def _on_book(self, ev: BookEvent) -> None:
        token = ev.asset_id
        if ev.action == "clear":
            for store in (self._consumed, self._level_size, self._traded):
                for key in [k for k in store if k[0] == token]:
                    del store[key]
            return
        key = _key(token, ev.side, ev.price)
        self._consumed.pop(key, None)
        previous = self._level_size.get(key, ev.size if ev.action == "level" else 0.0)
        self._level_size[key] = ev.size
        traded = self._traded.pop(key, 0.0)
        resting = self._resting.get(token)
        if not resting:
            return
        now = self.loop.now_ns
        for order in resting:
            if order.done:
                continue
            if order.book_side == ev.side and abs(order.price - ev.price) < _EPS:
                if self.queue_mode == "optimistic" and ev.action == "delta":
                    cancels = max(0.0, previous - ev.size - traded)
                    order.queue_ahead = max(0.0, order.queue_ahead - cancels)
                order.queue_ahead = min(order.queue_ahead, ev.size)
            elif order.book_side != ev.side and ev.size > 0:
                # The other side of the book moved onto our price. With us resting
                # there, that incoming order would have matched us.
                onto = (order.side == BUY and ev.price <= order.price + _EPS) or (
                    order.side == SELL and ev.price >= order.price - _EPS
                )
                if onto:
                    self._fill(order, order.price, min(ev.size, order.remaining), MAKER, now)
        self._prune(token)

    def _on_trade(self, tr: Trade) -> None:
        if tr.venue != "polymarket":
            return
        for side in ("bid", "ask"):
            self._traded[_key(tr.asset, side, tr.price)] += tr.size
        resting = self._resting.get(tr.asset)
        if not resting:
            return
        now = self.loop.now_ns
        for order in resting:
            if order.done:
                continue
            through = (order.side == BUY and tr.price < order.price - _EPS) or (
                order.side == SELL and tr.price > order.price + _EPS
            )
            if through:
                self._fill(order, order.price, min(tr.size, order.remaining), MAKER, now)
            elif abs(tr.price - order.price) < _EPS:
                if tr.size > order.queue_ahead + _EPS:
                    self._fill(order, order.price, min(tr.size - order.queue_ahead, order.remaining), MAKER, now)
                order.queue_ahead = max(0.0, order.queue_ahead - tr.size)
        self._prune(tr.asset)


def _size_at(levels: dict[float, float], price: float) -> float:
    size = levels.get(price)
    if size is not None:
        return size
    for p, s in levels.items():
        if abs(p - price) < _EPS:
            return s
    return 0.0
