"""Trading commands: ``backtest``, ``paper``, ``paper-report`` and ``strategies``."""

from __future__ import annotations

import argparse
import logging

from crypto_binaries.cli._common import csv, existing_dir
from crypto_binaries.cli.live import add_live_options, run_live
from crypto_binaries.strategies.registry import available_strategies, build_strategy, parse_overrides, settings

log = logging.getLogger("cbin")


def register(sub: argparse._SubParsersAction) -> None:
    bt = sub.add_parser("backtest", help="replay a recording through a strategy and the fill simulator")
    bt.add_argument("root", nargs="?", default="data")
    bt.add_argument("--series", default="btc-5m", help="comma-separated series to replay")
    _add_trading_options(bt)
    bt.add_argument("--latency-ms", default="150",
                    help="order delay in ms; comma-separated values run one backtest each, e.g. 0,150,500")
    bt.add_argument("--queue", default="conservative",
                    help="maker queue model: conservative, optimistic, or both comma-separated")
    bt.set_defaults(func=backtest)

    pt = sub.add_parser("paper", help="run a strategy on live data with simulated orders (no real money)")
    add_live_options(pt, out="data-paper")
    _add_trading_options(pt)
    pt.add_argument("--latency-ms", type=float, default=150.0, help="simulated order delay in ms")
    pt.add_argument("--queue", default="conservative", choices=["conservative", "optimistic"],
                    help="maker queue model")
    pt.add_argument("--settle-wait", type=float, default=1800.0,
                    help="after --duration, wait at most this many seconds for held markets to settle")
    pt.set_defaults(func=paper)

    pr = sub.add_parser("paper-report", help="show the results of saved paper sessions")
    pr.add_argument("root", nargs="?", default="data-paper")
    pr.add_argument("--offline", action="store_true", help="do not look up missing outcomes on Polymarket")
    pr.set_defaults(func=paper_report)

    st = sub.add_parser("strategies", help="list strategies and their settings")
    st.set_defaults(func=list_strategies)


def _add_trading_options(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--strategy", default="fair-value-taker", choices=sorted(available_strategies()))
    parser.add_argument("--set", dest="settings", action="append", default=[], metavar="KEY=VALUE",
                        help="strategy setting, repeatable (see `cbin strategies`), e.g. --set min_edge=0.05")
    parser.add_argument("--cash", type=float, default=1000.0, help="starting cash in $")
    parser.add_argument("--no-fees", action="store_true", help="turn trading fees off")
    parser.add_argument("--maker-rebates", action="store_true", help="credit maker rebates (optimistic)")


def _strategy(args: argparse.Namespace):
    try:
        return build_strategy(args.strategy, parse_overrides(args.settings))
    except ValueError as exc:
        raise SystemExit(str(exc)) from exc


def backtest(args: argparse.Namespace) -> None:
    from crypto_binaries.engine.backtest import BacktestConfig, format_report, run_backtest
    from crypto_binaries.execution import QUEUE_MODES, FeeModel

    root = existing_dir(args.root)
    latencies = [float(x) for x in csv(args.latency_ms)]
    queues = csv(args.queue)
    bad = sorted(set(queues) - set(QUEUE_MODES))
    if bad:
        raise SystemExit(f"unknown queue mode {bad}; choose from {list(QUEUE_MODES)}")
    fees = FeeModel(enabled=not args.no_fees, maker_rebates=args.maker_rebates)

    results = []
    for latency in latencies:
        for queue in queues:
            strategy = _strategy(args)  # a fresh one per run
            cfg = BacktestConfig(root=root, series=tuple(csv(args.series)), latency_ms=latency, queue=queue,
                                 start_cash=args.cash, fees=fees)
            log.info("running %s with %g ms delay, %s queue ...", args.strategy, latency, queue)
            results.append(run_backtest(strategy, cfg))
    print(format_report(results))


def paper(args: argparse.Namespace) -> None:
    from crypto_binaries.engine.paper import PaperConfig, run_paper
    from crypto_binaries.execution import FeeModel

    strategy = _strategy(args)
    fees = FeeModel(enabled=not args.no_fees, maker_rebates=args.maker_rebates)
    run_live(args, lambda live: run_paper(strategy, PaperConfig(
        live=live, latency_ms=args.latency_ms, queue=args.queue, start_cash=args.cash, fees=fees,
        settle_wait_s=args.settle_wait,
    )))


def paper_report(args: argparse.Namespace) -> None:
    from crypto_binaries.engine.paper import fetch_resolutions, report_folder

    root = existing_dir(args.root)
    try:
        print(report_folder(root, None if args.offline else fetch_resolutions))
    except ValueError as exc:
        raise SystemExit(str(exc)) from exc


def list_strategies(args: argparse.Namespace) -> None:
    for name, cls in sorted(available_strategies().items()):
        doc = (cls.__doc__ or "").strip().splitlines()
        print(f"{name}: {doc[0] if doc else ''}")
        for key, kind, default in settings(cls):
            print(f"    --set {key}=<{kind.__name__}>   default {default!r}")
