"""Live commands: ``record``. Also the options every live command shares."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
from collections.abc import Callable, Coroutine
from pathlib import Path
from typing import Any

from crypto_binaries.cli._common import csv
from crypto_binaries.core.credentials import MissingCredentials, load_dotenv
from crypto_binaries.instruments.updown import SeriesSpec
from crypto_binaries.venues.registry import available_feeds

DEFAULT_FEEDS = "chainlink,binance,coinbase,hyperliquid"


def register(sub: argparse._SubParsersAction) -> None:
    rec = sub.add_parser("record", help="record live market data to Parquet")
    add_live_options(rec, out="data")
    rec.set_defaults(func=record)


def add_live_options(parser: argparse.ArgumentParser, out: str) -> None:
    parser.add_argument("--series", default="btc-5m",
                        help="comma-separated ASSET-DURATION list, e.g. btc-5m,btc-15m,eth-5m")
    parser.add_argument("--feeds", default=DEFAULT_FEEDS,
                        help=f"price feeds: {', '.join(sorted(available_feeds()))}")
    parser.add_argument("--out", default=out, help="output directory")
    parser.add_argument("--duration", type=float, default=0.0, help="seconds to run (0 = until Ctrl-C)")
    parser.add_argument("--lookahead", type=int, default=1, help="future windows to keep open per series")
    parser.add_argument("--stats-every", type=float, default=30.0)
    parser.add_argument("--flush-s", type=float, default=2.0)
    parser.add_argument("--rotate-s", type=int, default=300)
    parser.add_argument("--predict-every", type=float, default=5.0,
                        help="seconds between fair-value predictions per event (0 = off)")


def run_live(args: argparse.Namespace, start: Callable[[Any], Coroutine]) -> None:
    """Build the live settings from ``args`` and run ``start(settings)`` until done or Ctrl-C."""
    from crypto_binaries.engine.live import LiveConfig

    load_dotenv()
    try:
        cfg = LiveConfig(
            series=tuple(SeriesSpec.parse(s) for s in csv(args.series)),
            feeds=tuple(csv(args.feeds)),
            out=Path(args.out),
            duration_s=args.duration,
            lookahead=args.lookahead,
            stats_every_s=args.stats_every,
            flush_s=args.flush_s,
            rotate_s=args.rotate_s,
            predict_every_s=args.predict_every,
        )
        with contextlib.suppress(KeyboardInterrupt):
            asyncio.run(start(cfg))
    except (ValueError, MissingCredentials) as exc:
        raise SystemExit(str(exc)) from exc


def record(args: argparse.Namespace) -> None:
    from crypto_binaries.engine.recorder import run_recorder

    run_live(args, run_recorder)
