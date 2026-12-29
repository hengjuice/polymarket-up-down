"""Paper trading: a strategy on live data, with simulated orders and no real money.

A live session (``engine/live.py``) supplies the events and records them. A
``Desk``, the same one backtests use, turns the strategy's orders into fills
by matching them against the live order book after the usual order delay, and
keeps the account. Nothing is ever sent to Polymarket.

Every finished order and every fill is also published on the bus, so it lands
in the ``orders`` and ``fills`` tables next to the market data. That gives two
checks afterwards:

- ``cbin paper-report <folder>`` rebuilds the results from disk, over every
  session in the folder (``report_folder``);
- ``cbin backtest <folder>`` replays the same data through the same strategy,
  which should trade almost identically.

When a timed session ends it stops trading, then waits for the markets it
still holds to settle. After Ctrl-C it stops at once; ``paper-report`` looks up
the outcomes that were missed.
"""

from __future__ import annotations

import asyncio
import logging
import math
import time
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx

from crypto_binaries.core.bus import Bus
from crypto_binaries.core.clock import LiveClock
from crypto_binaries.core.events import FillEvent, MarketMeta, OrderEvent, Resolution
from crypto_binaries.engine.backtest import event_table, max_drawdown
from crypto_binaries.engine.desk import Desk
from crypto_binaries.engine.live import LiveConfig, LiveSession
from crypto_binaries.execution.fees import FeeModel
from crypto_binaries.execution.orders import FILLED, Fill, Order
from crypto_binaries.execution.portfolio import EventLedger, Portfolio
from crypto_binaries.storage.reader import read_table
from crypto_binaries.strategies.base import Strategy
from crypto_binaries.venues.polymarket.gamma import fetch_event, parse_resolution

log = logging.getLogger("cbin")

MIN_EVENTS = 50


@dataclass(frozen=True)
class PaperConfig:
    live: LiveConfig
    latency_ms: float = 150.0
    queue: str = "conservative"
    start_cash: float = 1000.0
    fees: FeeModel = field(default_factory=FeeModel)
    settle_wait_s: float = 1800.0  # after a timed session, wait at most this long for held markets


class PaperTrader:
    """Puts a strategy on a live session's bus and reports what it does."""

    def __init__(self, session: LiveSession, strategy: Strategy, cfg: PaperConfig) -> None:
        self.strategy = strategy
        self.start_cash = cfg.start_cash
        self.session_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        self.bus = session.bus
        self.clock = LiveClock()
        self.desk = Desk(
            session.bus, self.clock, session.books,
            latency_ms=cfg.latency_ms, queue=cfg.queue, start_cash=cfg.start_cash, fees=cfg.fees,
        )
        self.desk.exchange.on_fill(self._on_fill)
        self.desk.exchange.on_done(self._on_done)
        self.bus.subscribe(self._on_resolution, Resolution)  # after the portfolio has booked it
        session.on_status.append(self.log_status)
        session.on_time_up.append(self._time_up)
        session.on_stop.append(self.close)
        self.desk.start(strategy)

    def flat(self) -> bool:
        """Nothing held and nothing in flight."""
        return not self.desk.portfolio.open_positions() and not self.desk.exchange.open_orders()

    def close(self) -> None:
        self.desk.exchange.close("session ended")
        self.clock.close()

    def log_status(self) -> None:
        value = self.desk.value()
        orders = self.desk.exchange.orders.values()
        resolved = [x for x in self.desk.portfolio.ledgers.values() if x.resolved]
        refused = "".join(f" | not sent: {n} x {why}" for why, n in self.desk.ctx.refused.items())
        log.info(
            "PAPER %s: account $%.2f (%+.2f) | orders %d, filled %d | open positions %d | settled %d, won %d%s",
            self.strategy.name, value, value - self.start_cash, len(orders),
            sum(1 for o in orders if o.filled > 0), len(self.desk.portfolio.open_positions()),
            len(resolved), sum(1 for x in resolved if x.total > 0), refused,
        )

    def report(self) -> str:
        portfolio, exchange = self.desk.portfolio, self.desk.exchange
        value = self.desk.value()
        return format_results(
            title=f"Paper session {self.session_id}, strategy {self.strategy.name} (simulated, no real orders)",
            ledgers=list(portfolio.ledgers.values()),
            orders=[(o.status, o.filled, o.reason) for o in exchange.orders.values()],
            extra=[
                f"Account: ${value:,.2f}, from ${self.start_cash:,.2f} ({value - self.start_cash:+,.2f}, "
                f"open positions at the best bid). Largest fall ${max_drawdown(self.desk.equity):,.2f}."
            ],
        )

    # ------------------------------------------------------------------ events

    def _time_up(self) -> None:
        self.desk.exchange.halt("session is ending")
        if not self.flat():
            log.info("time is up: no new orders; waiting for the open markets to settle")

    def _outcome(self, token: str) -> str:
        meta = self.desk.exchange.meta_by_token.get(token)
        return "?" if meta is None else ("UP" if token == meta.up_token else "DOWN")

    def _on_fill(self, f: Fill) -> None:
        outcome = self._outcome(f.token)
        log.info("PAPER %s %.1f %s at %.3f, fee $%.2f  %s  %s", f.side.upper(), f.size, outcome, f.price, f.fee,
                 f.slug, f.tag)
        self.bus.publish(
            FillEvent(
                session=self.session_id, strategy=self.strategy.name, order_id=f.order_id, slug=f.slug,
                outcome=outcome, token=f.token, side=f.side, price=f.price, size=f.size, fee=f.fee,
                liquidity=f.liquidity, tag=f.tag, ts_recv_ns=f.ts_ns,
            )
        )

    def _on_done(self, o: Order) -> None:
        if o.status != FILLED:
            log.info("PAPER order %d %s, %.1f of %.1f filled: %s  %s", o.id, o.status, o.filled, o.size, o.reason,
                     o.slug)
        self.bus.publish(
            OrderEvent(
                session=self.session_id, strategy=self.strategy.name, order_id=o.id, slug=o.slug,
                outcome=self._outcome(o.token), token=o.token, side=o.side, kind=o.kind, price=o.price,
                size=o.size, filled=o.filled, status=o.status, reason=o.reason, tag=o.tag,
                created_ns=o.created_ns, ts_recv_ns=self.clock.now_ns,
            )
        )

    def _on_resolution(self, res: Resolution) -> None:
        ledger = self.desk.portfolio.ledgers.get(res.slug)
        if ledger is not None:
            log.info("PAPER settled %s: %s won, P&L $%+.2f", res.slug, ledger.outcome, ledger.total)


async def run_paper(strategy: Strategy, cfg: PaperConfig, show: Callable[[str], None] = print) -> PaperTrader:
    """Trade until the session ends. The report is shown even if the session is interrupted."""
    session = LiveSession(cfg.live)
    trader = PaperTrader(session, strategy, cfg)
    try:
        await session.run(finished=trader.flat, finish_wait_s=cfg.settle_wait_s)
    finally:
        trader.close()
        show(trader.report())
    return trader


# ---------------------------------------------------------------------- results


def format_results(
    title: str, ledgers: list[EventLedger], orders: list[tuple[str, float, str]], extra: list[str]
) -> str:
    settled = [x for x in ledgers if x.resolved]
    lines = [title, *extra]
    won = sum(1 for x in settled if x.total > 0)
    lines.append(
        f"{len(orders)} orders, {sum(1 for _, filled, _ in orders if filled > 0)} filled. "
        f"{len(settled)} markets settled, {won} won: P&L ${sum(x.total for x in settled):+,.2f} "
        f"after ${sum(x.fees for x in settled):,.2f} fees. {len(ledgers) - len(settled)} still open."
    )
    if len(settled) < MIN_EVENTS:
        lines.append(f"Note: {len(settled)} settled markets. Results over so few are mostly luck.")
    if ledgers:
        lines += ["", *event_table(ledgers)]
    unfilled = Counter(reason for _, filled, reason in orders if not filled)
    if unfilled:
        lines += ["", "Orders not filled:"]
        lines += [f"  {n:>4} x {reason}" for reason, n in unfilled.most_common()]
    return "\n".join(lines)


def _events(root: Path, cls: type, table: str) -> list[Any]:
    read = read_table(root, table)
    if read.table is None:
        return []
    names = cls.__struct_fields__
    return [cls(**{k: v for k, v in row.items() if k in names}) for row in read.table.to_pylist()]


def report_folder(
    root: str | Path, fetch_missing: Callable[[list[MarketMeta]], list[Resolution]] | None = None
) -> str:
    """Rebuild the results of every paper session in ``root`` from the saved orders and fills."""
    root = Path(root)
    fills: list[FillEvent] = sorted(_events(root, FillEvent, "fills"), key=lambda f: f.ts_recv_ns)
    orders: list[OrderEvent] = _events(root, OrderEvent, "orders")
    if not orders and not fills:
        raise ValueError(f"no finished paper orders in {root}")
    metas = {m.slug: m for m in _events(root, MarketMeta, "markets")}
    results = {r.slug: r for r in _events(root, Resolution, "resolutions")}
    held = {f.slug for f in fills}
    missing = [metas[s] for s in sorted(held - set(results)) if s in metas]
    if missing and fetch_missing is not None:
        results.update({r.slug: r for r in fetch_missing(missing)})

    blocks = []
    for session in sorted({x.session for x in (*orders, *fills)}):
        bus = Bus()
        portfolio = Portfolio(bus, 0.0)
        for slug in held & set(metas):
            bus.publish(metas[slug])
        mine = [f for f in fills if f.session == session]
        for f in mine:
            portfolio.apply_fill(
                Fill(order_id=f.order_id, token=f.token, slug=f.slug, side=f.side, price=f.price, size=f.size,
                     fee=f.fee, liquidity=f.liquidity, ts_ns=f.ts_recv_ns, tag=f.tag)
            )
        for slug in {f.slug for f in mine} & set(results):
            bus.publish(results[slug])
        session_orders = [o for o in orders if o.session == session]
        names = sorted({x.strategy for x in (*session_orders, *mine)})
        blocks.append((session, names, list(portfolio.ledgers.values()), session_orders))

    parts = []
    if len(blocks) > 1:
        settled = [x for _, _, ledgers, _ in blocks for x in ledgers if x.resolved]
        parts.append(
            f"{len(blocks)} paper sessions, {len(settled)} markets settled, "
            f"{sum(1 for x in settled if x.total > 0)} won: P&L ${math.fsum(x.total for x in settled):+,.2f}."
        )
    parts += [
        format_results(
            f"Paper session {session}, strategy {', '.join(names)} (simulated, no real orders)",
            ledgers, [(o.status, o.filled, o.reason) for o in session_orders], [],
        )
        for session, names, ledgers, session_orders in blocks
    ]
    return "\n\n".join(parts)


def fetch_resolutions(metas: list[MarketMeta]) -> list[Resolution]:
    """Look up final outcomes on Gamma; markets that have none yet are left out."""

    async def run() -> list[Resolution]:
        out = []
        async with httpx.AsyncClient(timeout=10.0) as client:
            for meta in metas:
                try:
                    event = await fetch_event(client, meta.slug)
                except httpx.HTTPError as exc:
                    log.warning("could not look up %s: %s", meta.slug, exc)
                    continue
                res = parse_resolution(event, end_ns=meta.end_ns, ts_recv_ns=time.time_ns()) if event else None
                if res is not None:
                    out.append(res)
        return out

    return asyncio.run(run())
