"""Live recorder: connect the feeds, follow the markets, write everything to disk.

Wires the live pieces onto one bus:

- price feeds chosen by name (``venues.registry``);
- the Up or Down market registry, which opens a Polymarket order-book feed
  per market as markets appear and closes it after they end;
- the order-book store, feed statistics and the fair-value predictor;
- the Parquet sink, which records every event.

A paper-trading runner would wire the same pieces plus a strategy and the
simulated exchange, driven by a live clock (see docs/extending.md).
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import math
import time
from dataclasses import dataclass
from pathlib import Path

from crypto_binaries.core.bus import Bus
from crypto_binaries.core.events import BookEvent, MarketMeta
from crypto_binaries.instruments.updown import MarketRegistry, SeriesSpec
from crypto_binaries.marketdata.book import BookStore
from crypto_binaries.marketdata.stats import FeedStats
from crypto_binaries.models.fairvalue import FairValuePredictor
from crypto_binaries.storage.writer import ParquetSink
from crypto_binaries.venues.polymarket.clob import PolymarketMarketFeed
from crypto_binaries.venues.registry import available_feeds

log = logging.getLogger("cbin")


@dataclass(frozen=True)
class RecorderConfig:
    series: tuple[SeriesSpec, ...]
    feeds: tuple[str, ...]
    out: Path
    duration_s: float = 0.0  # 0 = until cancelled
    lookahead: int = 1
    stats_every_s: float = 30.0
    flush_s: float = 2.0
    rotate_s: int = 300
    predict_every_s: float = 5.0  # 0 = no predictions


async def run_recorder(cfg: RecorderConfig) -> None:
    feeds_by_name = available_feeds()
    unknown = sorted(set(cfg.feeds) - set(feeds_by_name))
    if unknown:
        raise ValueError(f"unknown feeds {unknown}; choose from {sorted(feeds_by_name)}")
    assets = sorted({s.asset for s in cfg.series})

    bus = Bus()
    sink = ParquetSink(cfg.out, flush_s=cfg.flush_s, rotate_s=cfg.rotate_s)
    stats = FeedStats()
    books = BookStore()
    bus.subscribe(sink)
    bus.subscribe(stats)
    bus.subscribe(books, BookEvent)

    stop = asyncio.Event()
    sink_stop = asyncio.Event()
    feeds = [feeds_by_name[name](bus, assets) for name in cfg.feeds]  # may raise MissingCredentials
    tasks: list[asyncio.Task] = [asyncio.create_task(f.run(stop), name=f.name) for f in feeds]

    predictor = None
    if cfg.predict_every_s > 0:
        if "chainlink" not in cfg.feeds:
            log.warning("predictions need the chainlink feed; none will be logged")
        predictor = FairValuePredictor(bus, books, every_s=cfg.predict_every_s)
        tasks.append(asyncio.create_task(predictor.run(stop), name="predictor"))

    market_feeds: dict[str, tuple[PolymarketMarketFeed, asyncio.Event, asyncio.Task]] = {}

    async def on_open(meta: MarketMeta) -> None:
        feed = PolymarketMarketFeed(bus, meta)
        feed_stop = asyncio.Event()
        task = asyncio.create_task(feed.run(feed_stop), name=feed.name)
        market_feeds[meta.slug] = (feed, feed_stop, task)

    async def on_close(meta: MarketMeta) -> None:
        entry = market_feeds.pop(meta.slug, None)
        if entry is None:
            return
        _, feed_stop, task = entry
        feed_stop.set()
        with contextlib.suppress(asyncio.TimeoutError, asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=5.0)
        books.drop([meta.up_token, meta.down_token])

    registry = MarketRegistry(bus, list(cfg.series), on_open=on_open, on_close=on_close, lookahead=cfg.lookahead)
    registry_task = asyncio.create_task(registry.run(stop), name="registry")
    sink_task = asyncio.create_task(sink.run(sink_stop), name="sink")

    log.info(
        "recording series=%s feeds=%s -> %s%s",
        ",".join(s.key for s in cfg.series),
        ",".join(cfg.feeds),
        cfg.out,
        f" for {cfg.duration_s:.0f}s" if cfg.duration_s else "",
    )
    started = time.monotonic()
    last_report = started
    try:
        while True:
            await asyncio.sleep(1.0)
            now = time.monotonic()
            if cfg.duration_s and now - started >= cfg.duration_s:
                break
            if now - last_report >= cfg.stats_every_s:
                _report(stats, books, sink, registry, feeds, market_feeds, predictor, now - last_report)
                last_report = now
    finally:
        log.info("stopping")
        stop.set()
        await asyncio.gather(registry_task, *tasks, return_exceptions=True)
        _report(stats, books, sink, registry, feeds, market_feeds, predictor, time.monotonic() - last_report)
        sink_stop.set()
        await asyncio.gather(sink_task, return_exceptions=True)
        log.info("rows written: %s", dict(sink.rows_written))


def _report(stats, books, sink, registry, feeds, market_feeds, predictor, interval_s: float) -> None:
    lines = stats.report(interval_s)
    pm_msgs = sum(f.msg_count for f, _, _ in market_feeds.values())
    errors = sum(f.parse_errors for f in feeds) + sum(f.parse_errors for f, _, _ in market_feeds.values())
    priced = ""
    if predictor is not None:
        with_strike = sum(1 for m in predictor.markets.values() if m.strike == m.strike)
        priced = f" | predictions={predictor.emitted} (markets with strike={with_strike})"
    log.info(
        "markets active=%d pending=%d resolved=%d | book checks=%d mismatches=%d | "
        "parse errors=%d | pm msgs=%d | buffered=%d%s",
        len(registry.active),
        len(registry.pending),
        len(registry.resolved),
        books.checks,
        books.mismatches,
        errors,
        pm_msgs,
        sink.buffered_rows(),
        priced,
    )
    for line in lines:
        log.info("  %s", line)
    now_ns = time.time_ns()
    for feed in feeds:
        silent_s = (now_ns - feed.last_msg_ns) / 1e9 if feed.last_msg_ns else math.inf
        if silent_s > 60 or feed.parse_errors:
            log.warning(
                "%s: %s (connected %d times, %d rejected or unreadable messages)",
                feed.name,
                "no data yet" if math.isinf(silent_s) else f"last message {silent_s:.0f} s ago",
                feed.connects,
                feed.parse_errors,
            )
