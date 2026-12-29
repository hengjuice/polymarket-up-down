"""The trading desk: everything between a strategy and the market data.

Backtests and paper trading both build a ``Desk``, so orders, fees, fills,
cash and P&L work identically in both. Only the clock and the source of the
events on the bus differ.

``books`` must already be subscribed to the bus, so that everything here reads
an up-to-date book.
"""

from __future__ import annotations

import math

from crypto_binaries.core.bus import Bus
from crypto_binaries.core.clock import Clock
from crypto_binaries.execution.fees import FeeModel
from crypto_binaries.execution.orders import BUY, Fill
from crypto_binaries.execution.portfolio import Portfolio
from crypto_binaries.execution.simulator import SimExchange
from crypto_binaries.marketdata.book import BookStore
from crypto_binaries.strategies.base import Context, Strategy


class Desk:
    def __init__(
        self,
        bus: Bus,
        clock: Clock,
        books: BookStore,
        *,
        latency_ms: float = 150.0,
        queue: str = "conservative",
        start_cash: float = 1000.0,
        fees: FeeModel | None = None,
        markout_s: tuple[float, ...] = (5.0, 30.0),
        equity_every_s: float = 5.0,
    ) -> None:
        self.clock = clock
        self.books = books
        self.exchange = SimExchange(bus, clock, books, latency_ms=latency_ms, queue=queue, fees=fees)
        self.portfolio = Portfolio(bus, start_cash)
        self.exchange.on_fill(self.portfolio.apply_fill)
        self.exchange.on_fill(self._schedule_markouts)
        self.markouts: dict[float, list[float]] = {h: [] for h in markout_s}  # per-share, in $
        self.equity: list[tuple[int, float]] = []
        clock.every(equity_every_s, lambda t: self.equity.append((t, self.value())))
        self.ctx = Context(bus, clock, self.exchange, self.portfolio, books)

    def start(self, strategy: Strategy) -> None:
        strategy.start(self.ctx)

    def value(self) -> float:
        """Cash plus open positions at their best bid."""
        return self.portfolio.equity(self.books)

    def _schedule_markouts(self, fill: Fill) -> None:
        """Note how far the price moved for (+) or against (-) the fill a little later."""
        for horizon in self.markouts:
            def sample(_: int, f: Fill = fill, h: float = horizon) -> None:
                book = self.books.books.get(f.token)
                mid = book.mid() if book else math.nan
                if not math.isnan(mid):
                    self.markouts[h].append(mid - f.price if f.side == BUY else f.price - mid)

            self.clock.call_at(fill.ts_ns + int(horizon * 1e9), sample)
