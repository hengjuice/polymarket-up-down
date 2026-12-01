"""Chainlink oracle prices via Polymarket's real-time data socket (RTDS).

Polymarket's crypto up/down markets settle on the Chainlink data stream (for
BTC: https://data.chain.link/streams/btc-usd), so this is the settlement
price, not just another BTC quote.

Observed 2026-11-28: subscribing with a per-symbol filter returns only a
history snapshot and then no live updates. Subscribing with an empty filter
streams ``update`` messages for every symbol (several per second in total),
so we subscribe to everything and filter here.

Update payload: ``{"symbol": "btc/usd", "timestamp": <ms>, "value": <float>,
"full_accuracy_value": "<int string>"}``. ``timestamp`` is the oracle
observation time and becomes ``ts_exch_ns``.

**This feed stopped working on 2026-11-30.** RTDS now answers every price
subscription with ``statusCode 400``: "Price topics moved to PolyBolt
(wss://ws-live-v2.polymarket.com/ws)". PolyBolt requires Polymarket CLOB API
credentials, plus a Chainlink Data Streams key for Chainlink prices; see
https://docs.polymarket.com/migrate/rtds-to-polybolt. The rejection is now
logged as an error instead of being ignored.
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from typing import Any

from crypto_binaries.bus import Bus
from crypto_binaries.events import PriceTick
from crypto_binaries.feeds.base import WsFeed
from crypto_binaries.timeutil import ms_to_ns

RTDS_URL = "wss://ws-live-data.polymarket.com"
TOPIC = "crypto_prices_chainlink"


class ChainlinkFeed(WsFeed):
    venue = "chainlink"
    ping_payload = "PING"
    ping_interval_s = 5.0
    stale_after_s = 20.0

    def __init__(self, bus: Bus, assets: Iterable[str], url: str = RTDS_URL) -> None:
        super().__init__(bus, url)
        self.symbols = {f"{a.lower()}/usd": a.upper() for a in assets}

    def subscribe_messages(self) -> list[str]:
        return [
            json.dumps(
                {
                    "action": "subscribe",
                    "subscriptions": [{"topic": TOPIC, "type": "*", "filters": ""}],
                }
            )
        ]

    def parse(self, msg: Any, ts_recv_ns: int) -> list[PriceTick]:
        return parse_chainlink(msg, self.symbols, ts_recv_ns)


def parse_chainlink(msg: Any, symbols: dict[str, str], ts_recv_ns: int) -> list[PriceTick]:
    if isinstance(msg, dict) and int(msg.get("statusCode") or 0) >= 400:
        # The server refused the subscription. Raising makes the feed log it as
        # an error instead of silently waiting for data that will never come.
        body = msg.get("body") or {}
        detail = body.get("message") if isinstance(body, dict) else body
        raise ConnectionError(f"server rejected the subscription ({msg['statusCode']}): {detail}")
    if not isinstance(msg, dict) or msg.get("topic") != TOPIC:
        return []
    payload = msg.get("payload") or {}
    asset = symbols.get(str(payload.get("symbol", "")).lower())
    if asset is None:
        return []
    if msg.get("type") == "update":
        return [_tick(asset, payload["timestamp"], payload["value"], ts_recv_ns)]
    if isinstance(payload.get("data"), list):  # history snapshot, if one is ever sent
        return [_tick(asset, d["timestamp"], d["value"], ts_recv_ns) for d in payload["data"]]
    return []


def _tick(asset: str, ts_ms: Any, value: Any, ts_recv_ns: int) -> PriceTick:
    return PriceTick(
        venue="chainlink",
        kind="oracle",
        asset=asset,
        ts_exch_ns=ms_to_ns(ts_ms),
        ts_recv_ns=ts_recv_ns,
        price=float(value),
    )
