"""Command line: ``cbin record`` and ``cbin inspect``."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
import sys
import time
from pathlib import Path

from crypto_binaries.book import BookStore
from crypto_binaries.bus import Bus
from crypto_binaries.events import BookEvent, MarketMeta
from crypto_binaries.feeds import UNDERLYING_FEEDS, PolymarketMarketFeed
from crypto_binaries.markets import MarketRegistry, SeriesSpec
from crypto_binaries.record import ParquetSink
from crypto_binaries.stats import FeedStats

log = logging.getLogger("cbin")


async def record(args: argparse.Namespace) -> None:
    series = [SeriesSpec.parse(s) for s in args.series.split(",") if s.strip()]
    feed_names = [f.strip() for f in args.feeds.split(",") if f.strip()]
    unknown = sorted(set(feed_names) - set(UNDERLYING_FEEDS))
    if unknown:
        raise SystemExit(f"unknown feeds {unknown}; choose from {sorted(UNDERLYING_FEEDS)}")
    assets = sorted({s.asset for s in series})

    bus = Bus()
    sink = ParquetSink(Path(args.out), flush_s=args.flush_s, rotate_s=args.rotate_s)
    stats = FeedStats()
    books = BookStore()
    bus.subscribe(sink)
    bus.subscribe(stats)
    bus.subscribe(books, BookEvent)

    stop = asyncio.Event()
    sink_stop = asyncio.Event()
    tasks: list[asyncio.Task] = []
    feeds = [UNDERLYING_FEEDS[name](bus, assets) for name in feed_names]
    for feed in feeds:
        tasks.append(asyncio.create_task(feed.run(stop), name=feed.name))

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

    registry = MarketRegistry(
        bus, series, on_open=on_open, on_close=on_close, lookahead=args.lookahead
    )
    registry_task = asyncio.create_task(registry.run(stop), name="registry")
    sink_task = asyncio.create_task(sink.run(sink_stop), name="sink")

    log.info(
        "recording series=%s feeds=%s -> %s%s",
        ",".join(s.key for s in series),
        ",".join(feed_names),
        args.out,
        f" for {args.duration:.0f}s" if args.duration else "",
    )
    started = time.monotonic()
    last_report = started
    try:
        while True:
            await asyncio.sleep(1.0)
            now = time.monotonic()
            if args.duration and now - started >= args.duration:
                break
            if now - last_report >= args.stats_every:
                _report(stats, books, sink, registry, feeds, market_feeds, now - last_report)
                last_report = now
    finally:
        log.info("stopping")
        stop.set()
        await asyncio.gather(registry_task, *tasks, return_exceptions=True)
        _report(stats, books, sink, registry, feeds, market_feeds, time.monotonic() - last_report)
        sink_stop.set()
        await asyncio.gather(sink_task, return_exceptions=True)
        log.info("rows written: %s", dict(sink.rows_written))


def _report(stats, books, sink, registry, feeds, market_feeds, interval_s: float) -> None:
    lines = stats.report(interval_s)
    pm_msgs = sum(f.msg_count for f, _, _ in market_feeds.values())
    errors = sum(f.parse_errors for f in feeds) + sum(f.parse_errors for f, _, _ in market_feeds.values())
    log.info(
        "markets active=%d pending=%d resolved=%d | book checks=%d mismatches=%d | "
        "parse errors=%d | pm msgs=%d | buffered=%d",
        len(registry.active),
        len(registry.pending),
        len(registry.resolved),
        books.checks,
        books.mismatches,
        errors,
        pm_msgs,
        sink.buffered_rows(),
    )
    for line in lines:
        log.info("  %s", line)


def inspect(args: argparse.Namespace) -> None:
    import pyarrow.parquet as pq

    root = Path(args.root)
    if not root.exists():
        raise SystemExit(f"{root} does not exist")
    for table_dir in sorted(p for p in root.iterdir() if p.is_dir()):
        files = sorted(table_dir.rglob("*.parquet"))
        rows = 0
        unreadable = 0
        for f in files:
            try:
                rows += pq.read_metadata(f).num_rows
            except Exception:  # noqa: BLE001 - file still open by a running recorder
                unreadable += 1
        note = f" ({unreadable} still open)" if unreadable else ""
        print(f"{table_dir.name:<12} {len(files):4d} files {rows:12,d} rows{note}")
        if table_dir.name in {"prices", "trades"} and files:
            table = pq.read_table(table_dir, columns=["venue", "asset"])
            counts = table.group_by(["venue", "asset"]).aggregate([("venue", "count")])
            for row in counts.to_pylist():
                print(f"    {row['venue']:<12} {row['asset'][:20]:<20} {row['venue_count']:10,d}")
        if table_dir.name in {"markets", "resolutions"} and files:
            for row in pq.read_table(table_dir).to_pylist()[-10:]:
                if table_dir.name == "markets":
                    print(f"    {row['slug']}  twap={row['twap_enabled']}/{row['twap_lookback_s']}s"
                          f"  fee={row['fee_rate']}")
                else:
                    print(f"    {row['slug']}  up={row['up_price']}  down={row['down_price']}")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="cbin", description=__doc__)
    parser.add_argument("-v", "--verbose", action="store_true")
    sub = parser.add_subparsers(dest="command", required=True)

    rec = sub.add_parser("record", help="record live market data to Parquet")
    rec.add_argument("--series", default="btc-5m",
                     help="comma-separated ASSET-DURATION list, e.g. btc-5m,btc-15m,eth-5m")
    rec.add_argument("--feeds", default="chainlink,binance,coinbase,hyperliquid",
                     help=f"underlying feeds: {','.join(UNDERLYING_FEEDS)}")
    rec.add_argument("--out", default="data", help="output directory")
    rec.add_argument("--duration", type=float, default=0.0, help="seconds to run (0 = until Ctrl-C)")
    rec.add_argument("--lookahead", type=int, default=1, help="future windows to keep open per series")
    rec.add_argument("--stats-every", type=float, default=30.0)
    rec.add_argument("--flush-s", type=float, default=2.0)
    rec.add_argument("--rotate-s", type=int, default=300)

    ins = sub.add_parser("inspect", help="summarize a recording directory")
    ins.add_argument("root", nargs="?", default="data")

    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname).1s %(name)s: %(message)s",
        stream=sys.stdout,
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("websockets").setLevel(logging.WARNING)

    if args.command == "record":
        with contextlib.suppress(KeyboardInterrupt):
            asyncio.run(record(args))
    elif args.command == "inspect":
        inspect(args)


if __name__ == "__main__":
    main()
