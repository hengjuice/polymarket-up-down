"""Research commands: ``calibrate``, ``reprice``, ``proxy-check`` and ``grade-history``."""

from __future__ import annotations

import argparse
import logging
from pathlib import Path

from crypto_binaries.cli._common import csv, existing_dir
from crypto_binaries.instruments.updown import SeriesSpec

log = logging.getLogger("cbin")


def register(sub: argparse._SubParsersAction) -> None:
    cal = sub.add_parser("calibrate", help="score logged predictions against resolutions")
    cal.add_argument("root", nargs="?", default="data")
    cal.add_argument("--models", default=None,
                     help="comma-separated model ids to compare (default: every model in the log)")
    cal.set_defaults(func=calibrate)

    rp = sub.add_parser("reprice", help="re-run fair-value models over a recording, for calibrate")
    rp.add_argument("root", nargs="?", default="data")
    rp.add_argument("--out", default=None, help="output folder (default: <root>-repriced); must be new or empty")
    rp.add_argument("--models", default=None, help="comma-separated model ids (default: all)")
    rp.add_argument("--series", default=None, help="comma-separated series (default: all recorded)")
    rp.add_argument("--every", type=float, default=5.0, help="seconds between predictions")
    rp.set_defaults(func=reprice)

    pcx = sub.add_parser("proxy-check", help="score Binance stand-ins against official strike/final prices")
    pcx.add_argument("root", nargs="?", default="history")
    pcx.add_argument("--series", default="btc-5m")
    pcx.set_defaults(func=proxy_check)

    gh = sub.add_parser("grade-history", help="grade the model over imported history against trade prices")
    gh.add_argument("root", nargs="?", default="history")
    gh.add_argument("--series", default="btc-5m")
    gh.add_argument("--price", default="smoothed", choices=["smoothed", "late", "latest"],
                    help="price the model sees: 5 s average, the same 2 s late (v3 live: ~1.5 s), or the latest (v4)")
    gh.set_defaults(func=grade_history)


def calibrate(args: argparse.Namespace) -> None:
    from crypto_binaries.research.calibration import load_scored, report

    root = existing_dir(args.root)
    print(report(load_scored(root, models=csv(args.models) or None)))


def reprice(args: argparse.Namespace) -> None:
    from crypto_binaries.engine.reprice import reprice as run, resolve_models

    root = existing_dir(args.root)
    out = Path(args.out) if args.out else root.with_name(root.name + "-repriced")
    try:
        models = resolve_models(csv(args.models) or None)
        log.info("repricing %s with %s -> %s", root, ", ".join(m.id for m in models), out)
        res = run(root, out, models=models, series=tuple(csv(args.series)), every_s=args.every)
    except ValueError as exc:
        raise SystemExit(str(exc)) from exc
    print(f"Replayed {res.events_replayed:,} events in {res.wall_s:.0f} s: "
          f"{res.predictions:,} predictions on {res.markets} markets ({res.resolutions} resolved) -> {res.out}")
    print(f"Compare the models with: uv run cbin calibrate {res.out}")


def proxy_check(args: argparse.Namespace) -> None:
    from crypto_binaries.research.proxy import evaluate, format_scores, load_markets, load_seconds

    spec = SeriesSpec.parse(args.series)
    try:
        markets = load_markets(args.root, spec.key)
        t0, seconds = load_seconds(args.root, spec.asset.upper())
    except ValueError as exc:
        raise SystemExit(str(exc)) from exc
    print(format_scores(evaluate(markets, t0, seconds)))


def grade_history(args: argparse.Namespace) -> None:
    from crypto_binaries.research.grade import grade, report

    spec = SeriesSpec.parse(args.series)
    try:
        g = grade(args.root, spec.key, spec.asset.upper(), price=args.price)
    except ValueError as exc:
        raise SystemExit(str(exc)) from exc
    print(report(g))
