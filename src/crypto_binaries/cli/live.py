"""Live commands: ``record``."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
from pathlib import Path

from crypto_binaries.cli._common import csv
from crypto_binaries.core.credentials import MissingCredentials, load_dotenv
from crypto_binaries.instruments.updown import SeriesSpec
from crypto_binaries.venues.registry import available_feeds

DEFAULT_FEEDS = "chainlink,binance,coinbase,hyperliquid"


def register(sub: argparse._SubParsersAction) -> None:
    rec = sub.add_parser("record", help="record live market data to Parquet")
    rec.add_argument("--series", default="btc-5m",
                     help="comma-separated ASSET-DURATION list, e.g. btc-5m,btc-15m,eth-5m")
    rec.add_argument("--feeds", default=DEFAULT_FEEDS,
                     help=f"price feeds: {', '.join(sorted(available_feeds()))}")
    rec.add_argument("--out", default="data", help="output directory")
    rec.add_argument("--duration", type=float, default=0.0, help="seconds to run (0 = until Ctrl-C)")
    rec.add_argument("--lookahead", type=int, default=1, help="future windows to keep open per series")
    rec.add_argument("--stats-every", type=float, default=30.0)
    rec.add_argument("--flush-s", type=float, default=2.0)
    rec.add_argument("--rotate-s", type=int, default=300)
    rec.add_argument("--predict-every", type=float, default=5.0,
                     help="seconds between fair-value predictions per event (0 = off)")
    rec.set_defaults(func=record)


def record(args: argparse.Namespace) -> None:
    from crypto_binaries.engine.recorder import RecorderConfig, run_recorder

    load_dotenv()
    try:
        cfg = RecorderConfig(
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
            asyncio.run(run_recorder(cfg))
    except (ValueError, MissingCredentials) as exc:
        raise SystemExit(str(exc)) from exc
