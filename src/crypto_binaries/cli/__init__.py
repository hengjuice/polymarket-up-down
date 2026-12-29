"""The ``cbin`` command. Each module here adds one group of subcommands.

- ``live``: record
- ``data``: inspect, import markets|binance|trades
- ``research``: calibrate, reprice, proxy-check, grade-history
- ``trading``: backtest, paper, paper-report, strategies

To add a command, give a module a ``register(sub)`` function that adds its
parsers with ``set_defaults(func=handler)``, and list it in ``COMMAND_GROUPS``.
"""

from __future__ import annotations

import argparse
import logging
import sys

from crypto_binaries.cli import data, live, research, trading

COMMAND_GROUPS = (live, data, research, trading)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="cbin", description="Record, research, backtest and paper trade Up or Down markets.")
    parser.add_argument("-v", "--verbose", action="store_true")
    sub = parser.add_subparsers(dest="command", required=True)
    for group in COMMAND_GROUPS:
        group.register(sub)
    return parser


def main(argv: list[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname).1s %(name)s: %(message)s",
        stream=sys.stdout,
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("websockets").setLevel(logging.WARNING)
    args.func(args)


if __name__ == "__main__":
    main()
