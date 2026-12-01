"""Hyperliquid perpetuals: best bid/offer and trades.

A second perp venue with an open API, useful as a cross-check on Binance and
as a fallback signal when Binance is unreachable (recorded separately, never
silently substituted).

- bbo: ``{"channel": "bbo", "data": {"coin", "time", "bbo": [bid|null, ask|null]}}``
  with each level ``{"px", "sz", "n"}``.
- trades: ``{"channel": "trades", "data": [{"coin", "side": "B"|"A", "px", "sz",
  "time", "tid"}]}``. We map ``B`` -> "buy" and ``A`` -> "sell" as the
  aggressor side; confirm against Hyperliquid's docs before relying on it.

The server drops idle connections, so we send ``{"method": "ping"}``.
"""

from __future__ import annotations

import json
import math
from collections.abc import Iterable
from typing import Any

from crypto_binaries.core.bus import Bus
from crypto_binaries.core.events import PriceTick, Trade
from crypto_binaries.venues.base import WsFeed
from crypto_binaries.venues.registry import register_feed
from crypto_binaries.core.timeutil import ms_to_ns

HYPERLIQUID_WS_URL = "wss://api.hyperliquid.xyz/ws"


@register_feed("hyperliquid")
class HyperliquidFeed(WsFeed):
    venue = "hyperliquid"
    ping_payload = json.dumps({"method": "ping"})
    ping_interval_s = 30.0
    stale_after_s = 30.0

    def __init__(self, bus: Bus, assets: Iterable[str], url: str = HYPERLIQUID_WS_URL) -> None:
        super().__init__(bus, url)
        self.coins = sorted(a.upper() for a in assets)

    def subscribe_messages(self) -> list[str]:
        frames = []
        for coin in self.coins:
            for kind in ("bbo", "trades"):
                frames.append(
                    json.dumps({"method": "subscribe", "subscription": {"type": kind, "coin": coin}})
                )
        return frames

    def parse(self, msg: Any, ts_recv_ns: int) -> list[Any]:
        return parse_hyperliquid(msg, set(self.coins), ts_recv_ns)


def parse_hyperliquid(msg: Any, coins: set[str], ts_recv_ns: int) -> list[Any]:
    if not isinstance(msg, dict):
        return []
    channel = msg.get("channel")
    data = msg.get("data")
    if channel == "bbo" and isinstance(data, dict):
        coin = data.get("coin")
        if coin not in coins:
            return []
        bid, ask = (data.get("bbo") or [None, None])[:2]
        return [
            PriceTick(
                venue="hyperliquid",
                kind="perp",
                asset=coin,
                ts_exch_ns=ms_to_ns(data.get("time")),
                ts_recv_ns=ts_recv_ns,
                bid=float(bid["px"]) if bid else math.nan,
                ask=float(ask["px"]) if ask else math.nan,
                bid_size=float(bid["sz"]) if bid else math.nan,
                ask_size=float(ask["sz"]) if ask else math.nan,
            )
        ]
    if channel == "trades" and isinstance(data, list):
        return [
            Trade(
                venue="hyperliquid",
                kind="perp",
                asset=t["coin"],
                ts_exch_ns=ms_to_ns(t.get("time")),
                ts_recv_ns=ts_recv_ns,
                price=float(t["px"]),
                size=float(t["sz"]),
                side={"B": "buy", "A": "sell"}.get(t.get("side"), ""),
                trade_id=str(t.get("tid") or ""),
            )
            for t in data
            if t.get("coin") in coins
        ]
    return []
