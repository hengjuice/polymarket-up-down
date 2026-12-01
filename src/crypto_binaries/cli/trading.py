"""Trading commands: ``backtest`` and ``strategies``."""

from __future__ import annotations

import argparse
import logging

from crypto_binaries.cli._common import csv, existing_dir
from crypto_binaries.strategies.registry import available_strategies, build_strategy, parse_overrides, settings

log = logging.getLogger("cbin")


def register(sub: argparse._SubParsersAction) -> None:
    bt = sub.add_parser("backtest", help="replay a recording through a strategy and the fill simulator")
    bt.add_argument("root", nargs="?", default="data")
    bt.add_argument("--series", default="btc-5m", help="comma-separated series to replay")
    bt.add_argument("--strategy", default="fair-value-taker", choices=sorted(available_strategies()))
    bt.add_argument("--set", dest="settings", action="append", default=[], metavar="KEY=VALUE",
                    help="strategy setting, repeatable (see `cbin strategies`), e.g. --set min_edge=0.05")
    bt.add_argument("--latency-ms", default="150",
                    help="order delay in ms; comma-separated values run one backtest each, e.g. 0,150,500")
    bt.add_argument("--queue", default="conservative",
                    help="maker queue model: conservative, optimistic, or both comma-separated")
    bt.add_argument("--cash", type=float, default=1000.0, help="starting cash in $")
    bt.add_argument("--no-fees", action="store_true", help="turn trading fees off")
    bt.add_argument("--maker-rebates", action="store_true", help="credit maker rebates (optimistic)")
    bt.set_defaults(func=backtest)

    st = sub.add_parser("strategies", help="list strategies and their settings")
    st.set_defaults(func=list_strategies)


def backtest(args: argparse.Namespace) -> None:
    from crypto_binaries.engine.backtest import BacktestConfig, format_report, run_backtest
    from crypto_binaries.execution import QUEUE_MODES, FeeModel

    root = existing_dir(args.root)
    latencies = [float(x) for x in csv(args.latency_ms)]
    queues = csv(args.queue)
    bad = sorted(set(queues) - set(QUEUE_MODES))
    if bad:
        raise SystemExit(f"unknown queue mode {bad}; choose from {list(QUEUE_MODES)}")
    try:
        overrides = parse_overrides(args.settings)
        build_strategy(args.strategy, overrides)  # validate settings before any run
    except ValueError as exc:
        raise SystemExit(str(exc)) from exc
    fees = FeeModel(enabled=not args.no_fees, maker_rebates=args.maker_rebates)

    results = []
    for latency in latencies:
        for queue in queues:
            cfg = BacktestConfig(root=root, series=tuple(csv(args.series)), latency_ms=latency, queue=queue,
                                 start_cash=args.cash, fees=fees)
            log.info("running %s with %g ms delay, %s queue ...", args.strategy, latency, queue)
            results.append(run_backtest(build_strategy(args.strategy, overrides), cfg))
    print(format_report(results))


def list_strategies(args: argparse.Namespace) -> None:
    for name, cls in sorted(available_strategies().items()):
        doc = (cls.__doc__ or "").strip().splitlines()
        print(f"{name}: {doc[0] if doc else ''}")
        for key, kind, default in settings(cls):
            print(f"    --set {key}=<{kind.__name__}>   default {default!r}")
