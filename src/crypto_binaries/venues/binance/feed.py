"""Binance USD-M perpetual futures: top of book and aggregated trades.

Perps usually move before spot, and Chainlink aggregates spot venues, so the
perp book is an early read on where the oracle is heading. This is the
highest-volume feed (hundreds of book updates per second for BTC).

Combined-stream messages look like ``{"stream": "...", "data": {...}}``:

- bookTicker: ``{"e": "bookTicker", "s": "BTCUSDT", "b", "B", "a", "A", "T", "E"}``
- aggTrade:   ``{"e": "aggTrade", "s", "a" (id), "p", "q", "T", "m"}``, where
  ``m`` is true when the buyer was the maker, i.e. the aggressor sold.

Binance restricts access from some jurisdictions. If it refuses to connect, the
feed reports ``disconnected`` and keeps retrying; it never substitutes another
venue.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from crypto_binaries.core.bus import Bus
from crypto_binaries.core.events import PriceTick, Trade
from crypto_binaries.venues.base import WsFeed
from crypto_binaries.venues.registry import register_feed
from crypto_binaries.core.timeutil import ms_to_ns

BINANCE_FUTURES_STREAM = "wss://fstream.binance.com/stream?streams="


@register_feed("binance")
class BinancePerpFeed(WsFeed):
    venue = "binance"
    stale_after_s = 15.0

    def __init__(self, bus: Bus, assets: Iterable[str], base_url: str = BINANCE_FUTURES_STREAM) -> None:
        symbols = {f"{a.upper()}USDT": a.upper() for a in assets}
        streams = "/".join(f"{s.lower()}@bookTicker/{s.lower()}@aggTrade" for s in symbols)
        super().__init__(bus, base_url + streams)
        self.symbols = symbols

    def subscribe_messages(self) -> list[str]:
        return []  # streams are selected in the URL

    def parse(self, msg: Any, ts_recv_ns: int) -> list[Any]:
        return parse_binance(msg, self.symbols, ts_recv_ns)


def parse_binance(msg: Any, symbols: dict[str, str], ts_recv_ns: int) -> list[Any]:
    if not isinstance(msg, dict):
        return []
    d = msg.get("data", msg)
    asset = symbols.get(d.get("s", ""))
    if asset is None:
        return []
    event = d.get("e")
    if event == "bookTicker":
        return [
            PriceTick(
                venue="binance",
                kind="perp",
                asset=asset,
                ts_exch_ns=ms_to_ns(d.get("T") or d.get("E")),
                ts_recv_ns=ts_recv_ns,
                bid=float(d["b"]),
                ask=float(d["a"]),
                bid_size=float(d["B"]),
                ask_size=float(d["A"]),
            )
        ]
    if event == "aggTrade":
        return [
            Trade(
                venue="binance",
                kind="perp",
                asset=asset,
                ts_exch_ns=ms_to_ns(d["T"]),
                ts_recv_ns=ts_recv_ns,
                price=float(d["p"]),
                size=float(d["q"]),
                side="sell" if d["m"] else "buy",
                trade_id=str(d["a"]),
            )
        ]
    return []
