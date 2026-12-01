"""Data commands: ``inspect`` and ``import markets|binance|trades``."""

from __future__ import annotations

import argparse
import logging

from crypto_binaries.cli._common import csv, day, existing_dir
from crypto_binaries.instruments.updown import SeriesSpec
from crypto_binaries.storage.reader import read_table

log = logging.getLogger("cbin")


def register(sub: argparse._SubParsersAction) -> None:
    ins = sub.add_parser("inspect", help="summarize a recording or history folder")
    ins.add_argument("root", nargs="?", default="data")
    ins.set_defaults(func=inspect)

    imp = sub.add_parser("import", help="import past data into a folder in the recorder's format")
    what = imp.add_subparsers(dest="what", required=True)

    im = what.add_parser("markets", help="past markets, outcomes and official strike/final prices (Gamma)")
    im.add_argument("--series", default="btc-5m", help="comma-separated series, e.g. btc-5m,eth-5m,btc-15m")
    im.add_argument("--since", default="2025-12-01", help="first month to import (YYYY-MM-DD; rounded to the month)")
    im.add_argument("--until", default=None, help="stop before this day (YYYY-MM-DD; default: now)")
    im.add_argument("--out", default="history", help="output folder")
    im.add_argument("--workers", type=int, default=4, help="parallel requests")
    im.set_defaults(func=import_markets)

    ib = what.add_parser("binance", help="Binance 1-second spot prices (data.binance.vision)")
    ib.add_argument("--symbols", default="BTCUSDT", help="comma-separated Binance symbols, e.g. BTCUSDT,ETHUSDT")
    ib.add_argument("--since", default="2026-02-01", help="first month to import (YYYY-MM-DD; rounded to the month)")
    ib.add_argument("--until", default=None, help="stop before this day (YYYY-MM-DD; default: now)")
    ib.add_argument("--out", default="history", help="output folder")
    ib.set_defaults(func=import_binance)

    it = what.add_parser("trades", help="every Polymarket trade of imported markets (Data API)")
    it.add_argument("--series", default="btc-5m")
    it.add_argument("--since", default="2026-02-01", help="first month to import (YYYY-MM-DD; rounded to the month)")
    it.add_argument("--until", default=None, help="stop before this day (YYYY-MM-DD; default: now)")
    it.add_argument("--every", type=int, default=1, help="keep 1 market in N (a systematic sample)")
    it.add_argument("--out", default="history", help="output folder (must already hold imported markets)")
    it.add_argument("--workers", type=int, default=8, help="parallel requests")
    it.set_defaults(func=import_trades)


def inspect(args: argparse.Namespace) -> None:
    root = existing_dir(args.root)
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


def import_markets(args: argparse.Namespace) -> None:
    from crypto_binaries.venues.polymarket.history_markets import format_summary, import_markets as run

    series = [SeriesSpec.parse(s) for s in csv(args.series)]
    log.info("importing %s markets since %s into %s", ",".join(s.key for s in series), args.since, args.out)
    summaries = run(args.out, series, day(args.since), _until(args), workers=args.workers, progress=log.info)
    print(format_summary(summaries))


def import_binance(args: argparse.Namespace) -> None:
    from crypto_binaries.venues.binance.history import import_binance as run

    for symbol in (s.upper() for s in csv(args.symbols)):
        log.info("importing Binance %s 1 s prices since %s into %s", symbol, args.since, args.out)
        s = run(args.out, symbol, day(args.since), _until(args), progress=log.info)
        note = f"; not published yet: {', '.join(s.missing_days)}" if s.missing_days else ""
        print(f"{symbol}: {s.seconds:,} seconds ({s.months_fetched} months fetched, "
              f"{s.months_cached} already on disk){note}")


def import_trades(args: argparse.Namespace) -> None:
    from crypto_binaries.venues.polymarket.history_trades import import_trades as run

    series = SeriesSpec.parse(args.series).key
    log.info("importing %s trades since %s (1 market in %d) into %s", series, args.since, args.every, args.out)
    try:
        s = run(args.out, series, day(args.since), _until(args), every=args.every,
                workers=args.workers, progress=log.info)
    except ValueError as exc:
        raise SystemExit(str(exc)) from exc
    print(f"{series}: {s.trades:,} trades in {s.markets:,} markets "
          f"({s.months_fetched} months fetched, {s.months_cached} already on disk)")


def _until(args: argparse.Namespace):
    return day(args.until) if args.until else None
