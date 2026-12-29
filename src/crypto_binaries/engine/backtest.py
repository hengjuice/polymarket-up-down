"""Run a strategy over a recording and report what it would have made.

``run_backtest`` wires the pieces together: replayed data goes onto a bus,
the order book is rebuilt, and a ``Desk`` (``engine/desk.py``, shared with
paper trading) runs the strategy against the fill simulator and keeps the
account. Along the way it samples equity (for drawdown) and fill markouts (for
adverse selection: how the price moved against a fill a few seconds later).
"""

from __future__ import annotations

import math
import time
from dataclasses import dataclass, field
from pathlib import Path

from crypto_binaries.marketdata.book import BookStore
from crypto_binaries.core.bus import Bus
from crypto_binaries.core.events import BookEvent
from crypto_binaries.core.clock import SimLoop
from crypto_binaries.engine.desk import Desk
from crypto_binaries.engine.replay import StreamFilter, load_stream
from crypto_binaries.execution.fees import FeeModel
from crypto_binaries.execution.orders import CANCELLED, REJECTED, Fill, Order
from crypto_binaries.execution.portfolio import EventLedger
from crypto_binaries.strategies.base import Strategy


@dataclass(frozen=True)
class BacktestConfig:
    root: Path
    series: tuple[str, ...] = ("btc-5m",)  # empty = every recorded series
    latency_ms: float = 150.0
    queue: str = "conservative"
    start_cash: float = 1000.0
    fees: FeeModel = field(default_factory=FeeModel)
    start_ns: int | None = None
    end_ns: int | None = None
    markout_s: tuple[float, ...] = (5.0, 30.0)
    equity_every_s: float = 5.0


@dataclass
class BacktestResult:
    config: BacktestConfig
    strategy: Strategy
    orders: list[Order]
    fills: list[Fill]
    ledgers: list[EventLedger]
    equity: list[tuple[int, float]]
    markouts: dict[float, list[float]]  # horizon -> per-share markouts in $
    final_equity: float
    open_positions: dict[str, float]
    events_replayed: int
    first_ns: int
    last_ns: int
    wall_s: float


def run_backtest(strategy: Strategy, cfg: BacktestConfig) -> BacktestResult:
    started = time.perf_counter()
    bus = Bus()
    loop = SimLoop(bus)
    books = BookStore()
    bus.subscribe(books, BookEvent)  # first, so everyone below reads the updated book
    desk = Desk(
        bus, loop, books, latency_ms=cfg.latency_ms, queue=cfg.queue, start_cash=cfg.start_cash, fees=cfg.fees,
        markout_s=cfg.markout_s, equity_every_s=cfg.equity_every_s,
    )
    desk.start(strategy)

    first_ns = None

    def tracked():
        nonlocal first_ns
        flt = StreamFilter(
            series=frozenset(cfg.series) if cfg.series else None,
            start_ns=cfg.start_ns,
            end_ns=cfg.end_ns,
        )
        for item in load_stream(cfg.root, flt):
            if first_ns is None:
                first_ns = item[0]
            yield item

    loop.run(tracked())
    final_equity = desk.value()
    desk.equity.append((loop.now_ns, final_equity))
    return BacktestResult(
        config=cfg,
        strategy=strategy,
        orders=list(desk.exchange.orders.values()),
        fills=list(desk.exchange.fills),
        ledgers=list(desk.portfolio.ledgers.values()),
        equity=desk.equity,
        markouts=desk.markouts,
        final_equity=final_equity,
        open_positions=desk.portfolio.open_positions(),
        events_replayed=loop.events,
        first_ns=first_ns or 0,
        last_ns=loop.now_ns,
        wall_s=time.perf_counter() - started,
    )


# ------------------------------------------------------------------ reporting


@dataclass(frozen=True)
class Summary:
    latency_ms: float
    queue: str
    hours: float
    orders: int
    filled_orders: int
    fill_rate: float  # filled shares / ordered shares
    events_traded: int
    events_resolved: int
    win_rate: float
    pnl_resolved: float
    fees: float
    pnl_total: float  # final equity - start cash (open positions at best bid)
    max_drawdown: float  # $
    markout: dict[float, float]  # horizon -> mean $ per share


def max_drawdown(equity: list[tuple[int, float]]) -> float:
    """Largest fall from a previous high, in $."""
    peak, worst = -math.inf, 0.0
    for _, value in equity:
        peak = max(peak, value)
        worst = max(worst, peak - value)
    return worst


def summarize(res: BacktestResult) -> Summary:
    ordered = sum(o.size for o in res.orders if o.status != REJECTED)
    filled = sum(o.filled for o in res.orders)
    resolved = [l for l in res.ledgers if l.resolved]
    wins = sum(1 for l in resolved if l.total > 0)
    return Summary(
        latency_ms=res.config.latency_ms,
        queue=res.config.queue,
        hours=(res.last_ns - res.first_ns) / 3.6e12 if res.first_ns else 0.0,
        orders=len(res.orders),
        filled_orders=sum(1 for o in res.orders if o.filled > 0),
        fill_rate=filled / ordered if ordered else math.nan,
        events_traded=len(res.ledgers),
        events_resolved=len(resolved),
        win_rate=wins / len(resolved) if resolved else math.nan,
        pnl_resolved=sum(l.total for l in resolved),
        fees=sum(l.fees for l in res.ledgers),
        pnl_total=res.final_equity - res.config.start_cash,
        max_drawdown=max_drawdown(res.equity),
        markout={h: (sum(v) / len(v) if v else math.nan) for h, v in res.markouts.items()},
    )


def format_report(results: list[BacktestResult]) -> str:
    if not results:
        return "No runs."
    first = results[0]
    s0 = summarize(first)
    lines = [
        f"Strategy {first.strategy.name} on {', '.join(first.config.series) or 'all series'}: "
        f"replayed {first.events_replayed:,} events covering {s0.hours:.2f} h "
        f"({first.wall_s:.1f} s wall time per run).",
    ]
    if s0.events_resolved < 50:
        lines.append(
            f"Note: {s0.events_resolved} resolved events traded. P&L over so few events is mostly luck; "
            "record longer before drawing conclusions."
        )
    lines.append("")
    lines.append("Runs (each row replays the same data with different execution assumptions):")
    horizons = list(first.config.markout_s)
    header = (
        f"  {'delay ms':>8} {'queue':<12}{'orders':>7}{'filled':>7}{'fill %':>8}{'events':>7}"
        f"{'win %':>7}{'P&L $':>10}{'fees $':>9}{'max DD $':>10}"
        + "".join(f"{'mk ' + format(h, 'g') + 's c':>11}" for h in horizons)
    )
    lines.append(header)
    for res in results:
        s = summarize(res)
        lines.append(
            f"  {s.latency_ms:>8.0f} {s.queue:<12}{s.orders:>7}{s.filled_orders:>7}"
            f"{_pct(s.fill_rate):>8}{s.events_resolved:>7}{_pct(s.win_rate):>7}"
            f"{s.pnl_total:>10.2f}{s.fees:>9.2f}{s.max_drawdown:>10.2f}"
            + "".join(f"{_cents(s.markout[h]):>11}" for h in horizons)
        )
    lines.append("  P&L = final equity - start cash, with any open positions valued at the best bid.")
    lines.append("  mk Ns c = average markout in cents per share N seconds after each fill "
                 "(negative = the price moved against the fill).")

    lines.append("")
    lines.append(f"Events traded in the first run ({first.config.latency_ms:g} ms, {first.config.queue}):")
    lines += event_table(first.ledgers)
    cancelled = [o for o in first.orders if o.status == CANCELLED and o.filled == 0]
    rejected = [o for o in first.orders if o.status == REJECTED]
    if cancelled or rejected:
        lines.append("")
        lines.append(f"Orders not filled in the first run: {len(cancelled)} cancelled, {len(rejected)} rejected.")
        reasons: dict[str, int] = {}
        for o in cancelled + rejected:
            reasons[o.reason] = reasons.get(o.reason, 0) + 1
        for reason, n in sorted(reasons.items(), key=lambda kv: -kv[1]):
            lines.append(f"  {n:>4} x {reason}")
    if first.open_positions:
        lines.append("")
        lines.append(f"{len(first.open_positions)} positions still open at the end of the data (no resolution yet).")
    return "\n".join(lines)


def event_table(ledgers: list[EventLedger]) -> list[str]:
    """One line per event traded."""
    lines = [f"  {'event':<30}{'bought':<16}{'avg px':>8}{'fees':>8}{'outcome':>9}{'P&L $':>9}"]
    for ledger in sorted(ledgers, key=lambda x: x.slug):
        bought = ", ".join(f"{sh:.1f} {side}" for side, sh in (ledger.shares_bought or {}).items()) or "-"
        shares = sum((ledger.shares_bought or {}).values())
        avg = ledger.cash_spent / shares if shares else math.nan
        outcome = ledger.outcome if ledger.resolved else "open"
        lines.append(
            f"  {ledger.slug:<30}{bought:<16}{avg:>8.3f}{ledger.fees:>8.2f}{outcome:>9}{ledger.total:>9.2f}"
        )
    return lines


def _pct(x: float) -> str:
    return "-" if math.isnan(x) else f"{x:.0%}"


def _cents(x: float) -> str:
    return "-" if math.isnan(x) else f"{x * 100:+.2f}"


__all__ = ["BacktestConfig", "BacktestResult", "Summary", "event_table", "format_report", "max_drawdown",
           "run_backtest", "summarize"]
