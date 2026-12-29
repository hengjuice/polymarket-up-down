"""Cash, positions and per-event P&L for a simulated account.

P&L for each event is split three ways:

- ``trading_pnl``: gains or losses from selling shares before the end, measured
  against their average cost.
- ``settlement_pnl``: what shares still held at the end paid ($1 or $0 each)
  minus their average cost.
- ``fees``: fees paid (negative if maker rebates were credited).

``total = trading_pnl + settlement_pnl - fees``.
"""

from __future__ import annotations

import math
from dataclasses import dataclass

from crypto_binaries.marketdata.book import BookStore
from crypto_binaries.core.bus import Bus
from crypto_binaries.core.events import MarketMeta, Resolution
from crypto_binaries.execution.orders import BUY, Fill

_EPS = 1e-9


@dataclass
class EventLedger:
    slug: str
    series: str = ""
    up_token: str = ""
    shares_bought: dict[str, float] | None = None  # outcome ("UP"/"DOWN") -> shares
    cash_spent: float = 0.0
    cash_received: float = 0.0
    fees: float = 0.0
    trading_pnl: float = 0.0
    settlement_pnl: float = 0.0
    outcome: str = ""  # "UP" | "DOWN" once resolved
    resolved: bool = False

    @property
    def total(self) -> float:
        return self.trading_pnl + self.settlement_pnl - self.fees


class Portfolio:
    def __init__(self, bus: Bus, start_cash: float = 1000.0) -> None:
        self.start_cash = start_cash
        self.cash = start_cash
        self.positions: dict[str, float] = {}
        self.avg_cost: dict[str, float] = {}
        self.ledgers: dict[str, EventLedger] = {}
        self._last_bid: dict[str, float] = {}
        self._meta_by_token: dict[str, MarketMeta] = {}
        self._meta_by_slug: dict[str, MarketMeta] = {}
        bus.subscribe(self._on_meta, MarketMeta)
        bus.subscribe(self._on_resolution, Resolution)

    def position(self, token: str) -> float:
        return self.positions.get(token, 0.0)

    def apply_fill(self, fill: Fill) -> None:
        ledger = self._ledger(fill.slug, fill.token)
        held = self.positions.get(fill.token, 0.0)
        avg = self.avg_cost.get(fill.token, 0.0)
        notional = fill.price * fill.size
        if fill.side == BUY:
            self.cash -= notional + fill.fee
            new_held = held + fill.size
            self.avg_cost[fill.token] = (held * avg + notional) / new_held
            self.positions[fill.token] = new_held
            ledger.cash_spent += notional
            outcome = self._outcome(fill.token)
            ledger.shares_bought[outcome] = ledger.shares_bought.get(outcome, 0.0) + fill.size
        else:
            self.cash += notional - fill.fee
            self.positions[fill.token] = max(held - fill.size, 0.0)
            ledger.cash_received += notional
            ledger.trading_pnl += (fill.price - avg) * fill.size
        ledger.fees += fill.fee

    def equity(self, books: BookStore) -> float:
        """Cash plus every position marked at its best bid (what it could be sold for now).

        When a token has no book at all (live: its feed dropped, or the event
        ended and awaits its result), the last known bid is used.
        """
        value = self.cash
        for token, shares in self.positions.items():
            if shares <= _EPS:
                continue
            book = books.books.get(token)
            if book is not None:
                bid = book.best_bid()
                self._last_bid[token] = 0.0 if math.isnan(bid) else bid
            value += shares * self._last_bid.get(token, 0.0)
        return value

    def open_positions(self) -> dict[str, float]:
        return {t: s for t, s in self.positions.items() if s > _EPS}

    # ------------------------------------------------------------------ bus handlers

    def _on_meta(self, meta: MarketMeta) -> None:
        self._meta_by_slug[meta.slug] = meta
        self._meta_by_token[meta.up_token] = meta
        self._meta_by_token[meta.down_token] = meta

    def _on_resolution(self, res: Resolution) -> None:
        meta = self._meta_by_slug.get(res.slug)
        if meta is None:
            return
        ledger = self.ledgers.get(res.slug)
        for token, payout in ((meta.up_token, res.up_price), (meta.down_token, res.down_price)):
            shares = self.positions.get(token, 0.0)
            if shares > _EPS and ledger is not None:
                self.cash += shares * payout
                ledger.settlement_pnl += (payout - self.avg_cost.get(token, 0.0)) * shares
                self.positions[token] = 0.0
        if ledger is not None:
            ledger.resolved = True
            ledger.outcome = "UP" if res.up_price == 1.0 else "DOWN"

    # ------------------------------------------------------------------ helpers

    def _ledger(self, slug: str, token: str) -> EventLedger:
        ledger = self.ledgers.get(slug)
        if ledger is None:
            meta = self._meta_by_token.get(token)
            ledger = self.ledgers[slug] = EventLedger(
                slug=slug,
                series=meta.series if meta else "",
                up_token=meta.up_token if meta else "",
                shares_bought={},
            )
        return ledger

    def _outcome(self, token: str) -> str:
        meta = self._meta_by_token.get(token)
        if meta is None:
            return "?"
        return "UP" if token == meta.up_token else "DOWN"
