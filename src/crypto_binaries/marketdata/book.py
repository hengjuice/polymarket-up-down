"""Local L2 order books rebuilt from ``BookEvent`` rows.

``BookStore`` subscribes to the bus and maintains one book per outcome token.
After every delta it compares its own best bid/ask with the best prices the
venue reported in that same message; ``mismatches`` counts disagreements,
which is a live integrity check on both the feed and the parser.

Polymarket prices sit on a 0.01 grid (at most ~99 levels a side), so a plain
dict with a linear scan for the best price is fast enough for now.
"""

from __future__ import annotations

import math

from crypto_binaries.core.events import BookEvent


class L2Book:
    __slots__ = ("bids", "asks")

    def __init__(self) -> None:
        self.bids: dict[float, float] = {}
        self.asks: dict[float, float] = {}

    def clear(self) -> None:
        self.bids.clear()
        self.asks.clear()

    def set(self, side: str, price: float, size: float) -> None:
        levels = self.bids if side == "bid" else self.asks
        if size > 0.0:
            levels[price] = size
        else:
            levels.pop(price, None)

    def best_bid(self) -> float:
        return max(self.bids) if self.bids else math.nan

    def best_ask(self) -> float:
        return min(self.asks) if self.asks else math.nan

    def mid(self) -> float:
        return (self.best_bid() + self.best_ask()) / 2.0


class BookStore:
    def __init__(self) -> None:
        self.books: dict[str, L2Book] = {}
        self.updates = 0
        self.checks = 0
        self.mismatches = 0

    def __call__(self, ev: BookEvent) -> None:
        book = self.books.get(ev.asset_id)
        if book is None:
            book = self.books[ev.asset_id] = L2Book()
        self.updates += 1
        if ev.action == "clear":
            book.clear()
            return
        book.set(ev.side, ev.price, ev.size)
        if ev.action == "delta":
            self._check(book, ev)

    def _check(self, book: L2Book, ev: BookEvent) -> None:
        # Polymarket reports an empty side as best_bid 0 / best_ask 1 (sentinels,
        # not prices). Observed 2026-11-28: with that handled, ~99.99% of
        # end-of-message checks agree; the rest are one-tick ordering noise
        # between rows of the same message.
        for reported, mine, empty in (
            (ev.best_bid, book.best_bid(), ev.best_bid <= 0.0),
            (ev.best_ask, book.best_ask(), ev.best_ask >= 1.0),
        ):
            if math.isnan(reported):
                continue
            self.checks += 1
            if empty:
                if not math.isnan(mine):
                    self.mismatches += 1
            elif math.isnan(mine) or abs(reported - mine) > 1e-9:
                self.mismatches += 1

    def drop(self, asset_ids: list[str]) -> None:
        for asset_id in asset_ids:
            self.books.pop(asset_id, None)
