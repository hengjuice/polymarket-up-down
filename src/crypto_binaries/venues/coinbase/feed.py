"""Coinbase Exchange spot ticker (BTC-USD etc.).

A USD-quoted spot venue, useful for rebuilding a proxy of the Chainlink
aggregate and measuring which venue leads the oracle.

Ticker message: ``{"type": "ticker", "product_id": "BTC-USD", "price",
"best_bid", "best_bid_size", "best_ask", "best_ask_size", "side", "time",
"trade_id", "last_size"}``. Each ticker follows a match, so we emit both a
quote and a trade. ``side`` is recorded exactly as Coinbase reports it; check
the Coinbase docs before treating it as the aggressor side.
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from typing import Any

from crypto_binaries.core.bus import Bus
from crypto_binaries.core.events import PriceTick, Trade
from crypto_binaries.venues.base import WsFeed
from crypto_binaries.venues.registry import register_feed
from crypto_binaries.core.timeutil import iso_to_ns

COINBASE_WS_URL = "wss://ws-feed.exchange.coinbase.com"


@register_feed("coinbase")
class CoinbaseFeed(WsFeed):
    venue = "coinbase"
    stale_after_s = 30.0

    def __init__(self, bus: Bus, assets: Iterable[str], url: str = COINBASE_WS_URL) -> None:
        super().__init__(bus, url)
        self.products = {f"{a.upper()}-USD": a.upper() for a in assets}

    def subscribe_messages(self) -> list[str]:
        return [
            json.dumps(
                {"type": "subscribe", "product_ids": sorted(self.products), "channels": ["ticker"]}
            )
        ]

    def parse(self, msg: Any, ts_recv_ns: int) -> list[Any]:
        return parse_coinbase(msg, self.products, ts_recv_ns)


def parse_coinbase(msg: Any, products: dict[str, str], ts_recv_ns: int) -> list[Any]:
    if not isinstance(msg, dict) or msg.get("type") != "ticker":
        return []
    asset = products.get(msg.get("product_id", ""))
    if asset is None:
        return []
    ts_exch = iso_to_ns(msg.get("time"))
    price = float(msg["price"])
    out: list[Any] = [
        PriceTick(
            venue="coinbase",
            kind="spot",
            asset=asset,
            ts_exch_ns=ts_exch,
            ts_recv_ns=ts_recv_ns,
            price=price,
            bid=float(msg["best_bid"]),
            ask=float(msg["best_ask"]),
            bid_size=float(msg.get("best_bid_size") or "nan"),
            ask_size=float(msg.get("best_ask_size") or "nan"),
        )
    ]
    if msg.get("last_size"):
        out.append(
            Trade(
                venue="coinbase",
                kind="spot",
                asset=asset,
                ts_exch_ns=ts_exch,
                ts_recv_ns=ts_recv_ns,
                price=price,
                size=float(msg["last_size"]),
                side=str(msg.get("side") or ""),
                trade_id=str(msg.get("trade_id") or ""),
            )
        )
    return out
