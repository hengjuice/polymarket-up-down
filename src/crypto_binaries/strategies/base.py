"""The interface every strategy is written against.

A strategy never talks to an exchange, a clock or a file directly. It gets a
``Context`` and uses only that: market data arrives through the bus, time and
timers come from the context, and orders go through ``buy`` / ``sell`` /
``cancel``. In a backtest the context is backed by the replay loop and the
fill simulator; in paper trading by wall time, live data and the same
simulator, so a strategy runs unchanged in both.
"""

from __future__ import annotations

import math
from collections.abc import Callable
from typing import ClassVar

from crypto_binaries.core.bus import Bus
from crypto_binaries.core.clock import Clock
from crypto_binaries.core.events import MarketMeta
from crypto_binaries.execution.orders import BUY, SELL, TAKER, Order
from crypto_binaries.execution.portfolio import Portfolio
from crypto_binaries.execution.simulator import SimExchange
from crypto_binaries.marketdata.book import BookStore


class Context:
    def __init__(self, bus: Bus, loop: Clock, exchange: SimExchange, portfolio: Portfolio, books: BookStore) -> None:
        self.bus = bus
        self.books = books
        self.exchange = exchange
        self.portfolio = portfolio
        self.markets: dict[str, MarketMeta] = {}
        self.refused: dict[str, int] = {}  # orders never sent -> how many times
        self._loop = loop
        bus.subscribe(self._on_meta, MarketMeta)

    # ---- time
    @property
    def now_ns(self) -> int:
        return self._loop.now_ns

    def every(self, interval_s: float, fn: Callable[[int], None]) -> None:
        self._loop.every(interval_s, fn)

    def call_later(self, delay_s: float, fn: Callable[[int], None]) -> None:
        self._loop.call_later(delay_s, fn)

    # ---- market data
    def best_bid(self, token: str) -> float:
        book = self.books.books.get(token)
        return book.best_bid() if book else math.nan

    def best_ask(self, token: str) -> float:
        book = self.books.books.get(token)
        return book.best_ask() if book else math.nan

    # ---- trading
    def buy(self, token: str, price: float, size: float, kind: str = TAKER, tag: str = "") -> Order | None:
        """Buy shares. Returns None if the account cannot pay for them."""
        reserved = sum(o.remaining * o.price for o in self.exchange.open_orders() if o.side == BUY)
        available = self.portfolio.cash - reserved
        if price * size > available + 1e-9:
            self._refuse("buy: not enough cash")
            return None
        return self.exchange.submit(token, BUY, price, size, kind, tag=tag)

    def sell(self, token: str, price: float, size: float, kind: str = TAKER, tag: str = "") -> Order | None:
        """Sell shares you hold. Polymarket has no short selling: buy the other outcome instead."""
        pending = sum(o.remaining for o in self.exchange.open_orders(token) if o.side == SELL)
        available = self.portfolio.position(token) - pending
        if size > available + 1e-9:
            self._refuse("sell: not enough shares")
            return None
        return self.exchange.submit(token, SELL, price, size, kind, tag=tag)

    def cancel(self, order_id: int) -> bool:
        return self.exchange.cancel(order_id)

    def position(self, token: str) -> float:
        return self.portfolio.position(token)

    def _refuse(self, reason: str) -> None:
        self.refused[reason] = self.refused.get(reason, 0) + 1

    def _on_meta(self, meta: MarketMeta) -> None:
        self.markets[meta.slug] = meta


class Strategy:
    """Base class for strategies.

    - ``name``: the id used on the command line (``--strategy name``).
    - ``Config``: an optional dataclass of settings; the CLI fills it from
      ``--set key=value`` and the constructor receives it as ``config=``.
    - ``start(ctx)``: subscribe to the bus and set timers on the context.

    Register a subclass with ``@register_strategy`` (strategies/registry.py).
    """

    name: ClassVar[str] = "strategy"
    Config: ClassVar[type | None] = None

    def start(self, ctx: Context) -> None:
        raise NotImplementedError
