"""Command line: ``cbin record``, ``inspect``, ``calibrate``, ``reprice`` and ``backtest``."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
import math
import sys
import time
from pathlib import Path

from crypto_binaries.book import BookStore
from crypto_binaries.bus import Bus
from crypto_binaries.credentials import MissingCredentials, load_dotenv
from crypto_binaries.events import BookEvent, MarketMeta
from crypto_binaries.fairvalue import FairValuePredictor
from crypto_binaries.feeds import UNDERLYING_FEEDS, PolymarketMarketFeed
from crypto_binaries.markets import MarketRegistry, SeriesSpec
from crypto_binaries.record import ParquetSink
from crypto_binaries.record.reader import read_table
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
    try:
        feeds = [UNDERLYING_FEEDS[name](bus, assets) for name in feed_names]
    except MissingCredentials as exc:
        raise SystemExit(str(exc)) from exc
    for feed in feeds:
        tasks.append(asyncio.create_task(feed.run(stop), name=feed.name))

    predictor = None
    if args.predict_every > 0:
        if "chainlink" not in feed_names:
            log.warning("predictions need the chainlink feed; none will be logged")
        predictor = FairValuePredictor(bus, books, every_s=args.predict_every)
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
                _report(stats, books, sink, registry, feeds, market_feeds, predictor, now - last_report)
                last_report = now
    finally:
        log.info("stopping")
        stop.set()
        await asyncio.gather(registry_task, *tasks, return_exceptions=True)
        _report(stats, books, sink, registry, feeds, market_feeds, predictor,
                time.monotonic() - last_report)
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


def inspect(args: argparse.Namespace) -> None:
    root = Path(args.root)
    if not root.exists():
        raise SystemExit(f"{root} does not exist")
    for table_dir in sorted(p for p in root.iterdir() if p.is_dir()):
        name = table_dir.name
        read = read_table(root, name)
        rows = read.table.num_rows if read.table is not None else 0
        note = f" ({read.skipped} still open)" if read.skipped else ""
        print(f"{name:<12} {read.files:4d} files {rows:12,d} rows{note}")
        if read.table is None:
            continue
        if name in {"prices", "trades"}:
            counts = read.table.group_by(["venue", "asset"]).aggregate([("venue", "count")])
            for row in counts.to_pylist():
                print(f"    {row['venue']:<12} {row['asset'][:20]:<20} {row['venue_count']:10,d}")
        elif name == "markets":
            for row in read.table.to_pylist()[-10:]:
                print(f"    {row['slug']}  rule={row.get('settle_rule')}"
                      f"  twap={row['twap_enabled']}/{row['twap_lookback_s']}s  fee={row['fee_rate']}")
        elif name == "resolutions":
            for row in read.table.to_pylist()[-10:]:
                print(f"    {row['slug']}  up={row['up_price']}  down={row['down_price']}")
        elif name == "predictions":
            counts = read.table.group_by(["slug"]).aggregate([("slug", "count")])
            print(f"    {counts.num_rows} events priced")


def calibrate(args: argparse.Namespace) -> None:
    from crypto_binaries.calibration import load_scored, report

    root = Path(args.root)
    if not root.exists():
        raise SystemExit(f"{root} does not exist")
    models = [m.strip() for m in args.models.split(",") if m.strip()] if args.models else None
    print(report(load_scored(root, models=models)))


def reprice_cmd(args: argparse.Namespace) -> None:
    from crypto_binaries.reprice import reprice, resolve_models

    root = Path(args.root)
    if not root.exists():
        raise SystemExit(f"{root} does not exist")
    out = Path(args.out) if args.out else root.with_name(root.name + "-repriced")
    try:
        models = resolve_models([m.strip() for m in args.models.split(",") if m.strip()] if args.models else None)
        series = tuple(s.strip() for s in args.series.split(",") if s.strip()) if args.series else ()
        log.info("repricing %s with %s -> %s", root, ", ".join(m.id for m in models), out)
        res = reprice(root, out, models=models, series=series, every_s=args.every)
    except ValueError as exc:
        raise SystemExit(str(exc)) from exc
    print(
        f"Replayed {res.events_replayed:,} events in {res.wall_s:.0f} s: "
        f"{res.predictions:,} predictions on {res.markets} markets ({res.resolutions} resolved) -> {res.out}"
    )
    print(f"Compare the models with: uv run cbin calibrate {res.out}")


def import_cmd(args: argparse.Namespace) -> None:
    from datetime import datetime, timezone

    def day(text: str) -> datetime:
        return datetime.strptime(text, "%Y-%m-%d").replace(tzinfo=timezone.utc)

    until = day(args.until) if args.until else None
    if args.what == "markets":
        from crypto_binaries.history.markets import format_summary, import_markets

        series = [SeriesSpec.parse(s) for s in args.series.split(",") if s.strip()]
        log.info("importing %s markets since %s into %s", ",".join(s.key for s in series), args.since, args.out)
        summaries = import_markets(
            args.out, series, day(args.since), until, workers=args.workers, progress=log.info
        )
        print(format_summary(summaries))
    elif args.what == "binance":
        from crypto_binaries.history.binance import import_binance

        for symbol in (s.strip().upper() for s in args.symbols.split(",") if s.strip()):
            log.info("importing Binance %s 1 s prices since %s into %s", symbol, args.since, args.out)
            s = import_binance(args.out, symbol, day(args.since), until, progress=log.info)
            note = f"; not published yet: {', '.join(s.missing_days)}" if s.missing_days else ""
            print(f"{symbol}: {s.seconds:,} seconds ({s.months_fetched} months fetched, "
                  f"{s.months_cached} already on disk){note}")
    elif args.what == "trades":
        from crypto_binaries.history.trades import import_trades

        series = SeriesSpec.parse(args.series).key
        log.info("importing %s trades since %s (1 market in %d) into %s", series, args.since, args.every, args.out)
        try:
            s = import_trades(args.out, series, day(args.since), until, every=args.every,
                              workers=args.workers, progress=log.info)
        except ValueError as exc:
            raise SystemExit(str(exc)) from exc
        print(f"{series}: {s.trades:,} trades in {s.markets:,} markets "
              f"({s.months_fetched} months fetched, {s.months_cached} already on disk)")


def grade_history(args: argparse.Namespace) -> None:
    from crypto_binaries.history.grade import grade, report

    spec = SeriesSpec.parse(args.series)
    try:
        g = grade(args.root, spec.key, spec.asset.upper())
    except ValueError as exc:
        raise SystemExit(str(exc)) from exc
    print(report(g))


def proxy_check(args: argparse.Namespace) -> None:
    from crypto_binaries.history.proxy import evaluate, format_scores, load_markets, load_seconds

    spec = SeriesSpec.parse(args.series)
    try:
        markets = load_markets(args.root, spec.key)
        t0, seconds = load_seconds(args.root, spec.asset.upper())
    except ValueError as exc:
        raise SystemExit(str(exc)) from exc
    print(format_scores(evaluate(markets, t0, seconds)))


def backtest(args: argparse.Namespace) -> None:
    from crypto_binaries.backtest import BacktestConfig, format_report, run_backtest
    from crypto_binaries.sim import QUEUE_MODES, FeeModel
    from crypto_binaries.strategies import STRATEGIES, FairValueTakerConfig

    root = Path(args.root)
    if not root.exists():
        raise SystemExit(f"{root} does not exist")
    latencies = [float(x) for x in args.latency_ms.split(",") if x.strip()]
    queues = [q.strip() for q in args.queue.split(",") if q.strip()]
    bad = sorted(set(queues) - set(QUEUE_MODES))
    if bad:
        raise SystemExit(f"unknown queue mode {bad}; choose from {list(QUEUE_MODES)}")
    series = tuple(s.strip() for s in args.series.split(",") if s.strip())
    fees = FeeModel(enabled=not args.no_fees, maker_rebates=args.maker_rebates)

    results = []
    for latency in latencies:
        for queue in queues:
            strategy = STRATEGIES[args.strategy](
                config=FairValueTakerConfig(model=args.model, min_edge=args.min_edge, stake=args.stake)
            )
            cfg = BacktestConfig(
                root=root, series=series, latency_ms=latency, queue=queue,
                start_cash=args.cash, fees=fees,
            )
            log.info("running %s with %g ms delay, %s queue ...", args.strategy, latency, queue)
            results.append(run_backtest(strategy, cfg))
    print(format_report(results))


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
    rec.add_argument("--predict-every", type=float, default=5.0,
                     help="seconds between fair-value predictions per event (0 = off)")

    ins = sub.add_parser("inspect", help="summarize a recording directory")
    ins.add_argument("root", nargs="?", default="data")

    cal = sub.add_parser("calibrate", help="score logged predictions against resolutions")
    cal.add_argument("root", nargs="?", default="data")
    cal.add_argument("--models", default=None,
                     help="comma-separated model ids to compare (default: every model in the log)")

    rp = sub.add_parser("reprice", help="re-run fair-value models over a recording, for calibrate")
    rp.add_argument("root", nargs="?", default="data")
    rp.add_argument("--out", default=None, help="output folder (default: <root>-repriced); must be new or empty")
    rp.add_argument("--models", default=None, help="comma-separated model ids (default: all)")
    rp.add_argument("--series", default=None, help="comma-separated series (default: all recorded)")
    rp.add_argument("--every", type=float, default=5.0, help="seconds between predictions")

    imp = sub.add_parser("import", help="import past data into a folder in the recorder's format")
    imp_sub = imp.add_subparsers(dest="what", required=True)
    im = imp_sub.add_parser("markets", help="past markets, outcomes and official strike/final prices (Gamma)")
    im.add_argument("--series", default="btc-5m", help="comma-separated series, e.g. btc-5m,eth-5m,btc-15m")
    im.add_argument("--since", default="2025-12-01", help="first month to import (YYYY-MM-DD; rounded to the month)")
    im.add_argument("--until", default=None, help="stop before this day (YYYY-MM-DD; default: now)")
    im.add_argument("--out", default="history", help="output folder")
    im.add_argument("--workers", type=int, default=4, help="parallel requests")
    ib = imp_sub.add_parser("binance", help="Binance 1-second spot prices (data.binance.vision)")
    ib.add_argument("--symbols", default="BTCUSDT", help="comma-separated Binance symbols, e.g. BTCUSDT,ETHUSDT")
    ib.add_argument("--since", default="2026-02-01", help="first month to import (YYYY-MM-DD; rounded to the month)")
    ib.add_argument("--until", default=None, help="stop before this day (YYYY-MM-DD; default: now)")
    ib.add_argument("--out", default="history", help="output folder")

    it = imp_sub.add_parser("trades", help="every Polymarket trade of imported markets (Data API)")
    it.add_argument("--series", default="btc-5m")
    it.add_argument("--since", default="2026-02-01", help="first month to import (YYYY-MM-DD; rounded to the month)")
    it.add_argument("--until", default=None, help="stop before this day (YYYY-MM-DD; default: now)")
    it.add_argument("--every", type=int, default=1, help="keep 1 market in N (a systematic sample)")
    it.add_argument("--out", default="history", help="output folder (must already hold imported markets)")
    it.add_argument("--workers", type=int, default=8, help="parallel requests")

    gh = sub.add_parser("grade-history", help="grade model v3 over imported history against trade prices")
    gh.add_argument("root", nargs="?", default="history")
    gh.add_argument("--series", default="btc-5m")

    pcx = sub.add_parser("proxy-check", help="score Binance stand-ins against official strike/final prices")
    pcx.add_argument("root", nargs="?", default="history")
    pcx.add_argument("--series", default="btc-5m")

    bt = sub.add_parser("backtest", help="replay a recording through a strategy and the fill simulator")
    bt.add_argument("root", nargs="?", default="data")
    bt.add_argument("--series", default="btc-5m", help="comma-separated series to replay")
    bt.add_argument("--strategy", default="fair-value-taker", choices=["fair-value-taker"])
    bt.add_argument("--model", default="lognormal-v3", help="fair-value model id")
    bt.add_argument("--min-edge", type=float, default=0.03, help="minimum edge in $ per share after fees")
    bt.add_argument("--stake", type=float, default=50.0, help="$ per event")
    bt.add_argument("--latency-ms", default="150",
                    help="order delay in ms; comma-separated values run one backtest each, e.g. 0,150,500")
    bt.add_argument("--queue", default="conservative",
                    help="maker queue model: conservative, optimistic, or both comma-separated")
    bt.add_argument("--cash", type=float, default=1000.0, help="starting cash in $")
    bt.add_argument("--no-fees", action="store_true", help="turn trading fees off")
    bt.add_argument("--maker-rebates", action="store_true", help="credit maker rebates (optimistic)")

    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname).1s %(name)s: %(message)s",
        stream=sys.stdout,
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("websockets").setLevel(logging.WARNING)

    if args.command == "record":
        load_dotenv()
        with contextlib.suppress(KeyboardInterrupt):
            asyncio.run(record(args))
    elif args.command == "inspect":
        inspect(args)
    elif args.command == "calibrate":
        calibrate(args)
    elif args.command == "reprice":
        reprice_cmd(args)
    elif args.command == "import":
        import_cmd(args)
    elif args.command == "proxy-check":
        proxy_check(args)
    elif args.command == "grade-history":
        grade_history(args)
    elif args.command == "backtest":
        backtest(args)


if __name__ == "__main__":
    main()
