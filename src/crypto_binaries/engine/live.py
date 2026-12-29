"""A live session: connect the feeds, follow the markets, write everything to disk.

``LiveSession`` wires the live pieces onto one bus:

- price feeds chosen by name (``venues.registry``);
- the Up or Down market registry, which opens a Polymarket order-book feed
  per market as markets appear and closes it after they end;
- the order-book store and feed statistics;
- the Parquet sink, which records every event.

``cbin record`` runs it as is (``engine/recorder.py``). ``cbin paper`` adds a
strategy and the simulated exchange (``engine/paper.py``). Anything that wants
to join subscribes to ``session.bus`` before ``run`` and uses the hooks:
``on_status`` (every report), ``on_time_up`` (the requested duration has
passed) and ``on_stop`` (last chance to publish before files close).
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import math
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from crypto_binaries.core.bus import Bus
from crypto_binaries.core.events import BookEvent, FeedStatus, MarketMeta
from crypto_binaries.instruments.updown import MarketRegistry, SeriesSpec
from crypto_binaries.marketdata.book import BookStore
from crypto_binaries.marketdata.stats import FeedStats
from crypto_binaries.models.fairvalue import FairValuePredictor
from crypto_binaries.storage.writer import ParquetSink
from crypto_binaries.venues.polymarket.clob import PolymarketMarketFeed
from crypto_binaries.venues.registry import available_feeds

log = logging.getLogger("cbin")


@dataclass(frozen=True)
class LiveConfig:
    series: tuple[SeriesSpec, ...]
    feeds: tuple[str, ...]
    out: Path
    duration_s: float = 0.0  # 0 = until cancelled
    lookahead: int = 1
    stats_every_s: float = 30.0
    flush_s: float = 2.0
    rotate_s: int = 300
    predict_every_s: float = 5.0  # 0 = no predictions


class LiveSession:
    def __init__(self, cfg: LiveConfig) -> None:
        feeds_by_name = available_feeds()
        unknown = sorted(set(cfg.feeds) - set(feeds_by_name))
        if unknown:
            raise ValueError(f"unknown feeds {unknown}; choose from {sorted(feeds_by_name)}")
        assets = sorted({s.asset for s in cfg.series})

        self.cfg = cfg
        self.bus = Bus()
        self.sink = ParquetSink(cfg.out, flush_s=cfg.flush_s, rotate_s=cfg.rotate_s)
        self.stats = FeedStats()
        self.books = BookStore()
        self.bus.subscribe(self.sink)
        self.bus.subscribe(self.stats)
        self.bus.subscribe(self.books, BookEvent)
        self.bus.subscribe(self._on_feed_status, FeedStatus)
        self.feeds = [feeds_by_name[name](self.bus, assets) for name in cfg.feeds]  # may raise MissingCredentials
        self.predictor: FairValuePredictor | None = None
        if cfg.predict_every_s > 0:
            if "chainlink" not in cfg.feeds:
                log.warning("predictions need the chainlink feed; none will be logged")
            self.predictor = FairValuePredictor(self.bus, self.books, every_s=cfg.predict_every_s)
        self.registry = MarketRegistry(
            self.bus, list(cfg.series), on_open=self._open_market, on_close=self._close_market,
            lookahead=cfg.lookahead,
        )
        self.on_status: list[Callable[[], None]] = []
        self.on_time_up: list[Callable[[], None]] = []
        self.on_stop: list[Callable[[], None]] = []
        self._market_feeds: dict[str, tuple[PolymarketMarketFeed, asyncio.Event, asyncio.Task]] = {}

    async def run(self, *, finished: Callable[[], bool] | None = None, finish_wait_s: float = 0.0) -> None:
        """Run until the duration has passed, or until cancelled.

        With ``finished``, once the time is up the session opens no new markets
        and carries on until ``finished()`` is true or ``finish_wait_s`` passes.
        """
        cfg = self.cfg
        stop, sink_stop = asyncio.Event(), asyncio.Event()
        tasks = [asyncio.create_task(f.run(stop), name=f.name) for f in self.feeds]
        if self.predictor is not None:
            tasks.append(asyncio.create_task(self.predictor.run(stop), name="predictor"))
        tasks.append(asyncio.create_task(self.registry.run(stop), name="registry"))
        sink_task = asyncio.create_task(self.sink.run(sink_stop), name="sink")

        log.info(
            "recording series=%s feeds=%s -> %s%s",
            ",".join(s.key for s in cfg.series),
            ",".join(cfg.feeds),
            cfg.out,
            f" for {cfg.duration_s:.0f}s" if cfg.duration_s else "",
        )
        started = last_report = time.monotonic()
        time_up = False
        try:
            while True:
                await asyncio.sleep(1.0)
                now = time.monotonic()
                elapsed = now - started
                if cfg.duration_s and elapsed >= cfg.duration_s:
                    if not time_up:
                        time_up = self.registry.paused = True
                        for hook in self.on_time_up:
                            hook()
                    if finished is None or finished() or elapsed >= cfg.duration_s + finish_wait_s:
                        break
                if now - last_report >= cfg.stats_every_s:
                    self._report(now - last_report)
                    last_report = now
        finally:
            log.info("stopping")
            for hook in self.on_stop:
                hook()
            stop.set()
            await asyncio.gather(*tasks, return_exceptions=True)
            self._report(time.monotonic() - last_report)
            sink_stop.set()
            await asyncio.gather(sink_task, return_exceptions=True)
            log.info("rows written: %s", dict(self.sink.rows_written))

    # ------------------------------------------------------------------ order-book feeds

    async def _open_market(self, meta: MarketMeta) -> None:
        feed = PolymarketMarketFeed(self.bus, meta)
        feed_stop = asyncio.Event()
        task = asyncio.create_task(feed.run(feed_stop), name=feed.name)
        self._market_feeds[meta.slug] = (feed, feed_stop, task)

    async def _close_market(self, meta: MarketMeta) -> None:
        entry = self._market_feeds.pop(meta.slug, None)
        if entry is None:
            return
        _, feed_stop, task = entry
        feed_stop.set()
        with contextlib.suppress(asyncio.TimeoutError, asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=5.0)
        self.books.drop([meta.up_token, meta.down_token])

    def _on_feed_status(self, ev: FeedStatus) -> None:
        """Forget a market's book when its feed drops: nothing may be priced or filled on a frozen
        book. The feed starts with a full snapshot when it reconnects."""
        if ev.venue != "polymarket" or ev.status not in ("disconnected", "stale"):
            return
        entry = self._market_feeds.get(ev.name.removeprefix("polymarket:"))
        if entry is not None:
            meta = entry[0].meta
            self.books.drop([meta.up_token, meta.down_token])

    # ------------------------------------------------------------------ status

    def _report(self, interval_s: float) -> None:
        market_feeds = [f for f, _, _ in self._market_feeds.values()]
        errors = sum(f.parse_errors for f in (*self.feeds, *market_feeds))
        priced = ""
        if self.predictor is not None:
            with_strike = sum(1 for m in self.predictor.markets.values() if m.strike == m.strike)
            priced = f" | predictions={self.predictor.emitted} (markets with strike={with_strike})"
        log.info(
            "markets active=%d pending=%d resolved=%d | book checks=%d mismatches=%d | "
            "parse errors=%d | pm msgs=%d | buffered=%d%s",
            len(self.registry.active),
            len(self.registry.pending),
            len(self.registry.resolved),
            self.books.checks,
            self.books.mismatches,
            errors,
            sum(f.msg_count for f in market_feeds),
            self.sink.buffered_rows(),
            priced,
        )
        clock_warning = self.stats.clock_warning()
        if clock_warning:
            log.warning(clock_warning)
        for line in self.stats.report(interval_s):
            log.info("  %s", line)
        now_ns = time.time_ns()
        for feed in self.feeds:
            silent_s = (now_ns - feed.last_msg_ns) / 1e9 if feed.last_msg_ns else math.inf
            if silent_s > 60 or feed.parse_errors:
                log.warning(
                    "%s: %s (connected %d times, %d rejected or unreadable messages)%s",
                    feed.name,
                    "no data yet" if math.isinf(silent_s) else f"last message {silent_s:.0f} s ago",
                    feed.connects,
                    feed.parse_errors,
                    f"; NOT WORKING: {feed.last_error}" if feed.last_error else "",
                )
        for hook in self.on_status:
            hook()
