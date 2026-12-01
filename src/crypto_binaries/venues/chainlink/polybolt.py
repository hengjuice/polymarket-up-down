"""Chainlink oracle prices via Polymarket's PolyBolt WebSocket.

Polymarket's crypto up/down markets settle on Chainlink, so this is the
settlement price, not just another BTC quote. Until 2026-11-30 it came from
the public RTDS socket; Polymarket then moved price feeds to PolyBolt
(https://docs.polymarket.com/migrate/rtds-to-polybolt), which needs
Polymarket CLOB API credentials plus a Chainlink Data Streams key.

Per asset, two channels are recorded, both about once a second:

- ``price.crypto`` -> ``PriceTick(venue="chainlink", kind="oracle")``: the spot
  reference price the models use.
- ``price.crypto.twap`` (60 s window) -> ``PriceTick(venue="chainlink-twap",
  kind="twap")``: Chainlink's own 60-second average, the number TWAP-rule
  markets settle on.

Sign-in happens before subscribing; a refused sign-in raises with the
server's error code (secrets are never logged). Each subscription starts with
a two-minute history snapshot whose points do not name their symbol, so
snapshots are skipped and only live updates are recorded.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Iterable
from typing import Any

from crypto_binaries.core.bus import Bus
from crypto_binaries.core.credentials import PolyBoltCredentials
from crypto_binaries.core.events import PriceTick
from crypto_binaries.venues.base import WsFeed
from crypto_binaries.venues.registry import register_feed
from crypto_binaries.core.timeutil import ms_to_ns

POLYBOLT_URL = "wss://ws-live-v2.polymarket.com/ws"
SPOT = "price.crypto"
TWAP = "price.crypto.twap"
AUTH_TIMEOUT_S = 10.0


@register_feed("chainlink")
class ChainlinkFeed(WsFeed):
    venue = "chainlink"
    stale_after_s = 20.0  # the server pings every 25 s; prices arrive every second

    def __init__(
        self,
        bus: Bus,
        assets: Iterable[str],
        url: str = POLYBOLT_URL,
        credentials: PolyBoltCredentials | None = None,
    ) -> None:
        super().__init__(bus, url)
        self.credentials = credentials or PolyBoltCredentials.from_env()
        self.symbols = {f"{a.lower()}usd": a.upper() for a in assets}

    def subscribe_messages(self) -> list[str]:
        return [
            json.dumps(
                {
                    "op": "subscribe",
                    "rid": "s1",
                    "subscriptions": [
                        sub
                        for symbol in sorted(self.symbols)
                        for sub in (
                            {"channel": SPOT, "filter": {"symbol": symbol, "provider": "chainlink"}},
                            {
                                "channel": TWAP,
                                "filter": {"symbol": symbol, "window_seconds": 60, "provider": "chainlink"},
                            },
                        )
                    ],
                }
            )
        ]

    def auth_message(self) -> str:
        c = self.credentials
        return json.dumps(
            {
                "op": "auth",
                "rid": "a1",
                "auth": {"apiKey": c.api_key, "secret": c.api_secret, "passphrase": c.api_passphrase},
                "chainlink_api_key": c.chainlink_api_key,
            }
        )

    async def handshake(self, ws: Any) -> None:
        await ws.send(self.auth_message())
        loop = asyncio.get_running_loop()
        deadline = loop.time() + AUTH_TIMEOUT_S
        while True:
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise ConnectionError("PolyBolt sign-in timed out")
            raw = await asyncio.wait_for(ws.recv(), timeout=remaining)
            msg = json.loads(raw)
            op = msg.get("op") if isinstance(msg, dict) else None
            if op == "authed":
                break
            if op == "error":
                raise ConnectionError(f"PolyBolt sign-in refused: {msg.get('code')}")
        for frame in self.subscribe_messages():
            await ws.send(frame)

    def parse(self, msg: Any, ts_recv_ns: int) -> list[PriceTick]:
        return parse_polybolt(msg, self.symbols, ts_recv_ns)


def parse_polybolt(msg: Any, symbols: dict[str, str], ts_recv_ns: int) -> list[PriceTick]:
    if not isinstance(msg, dict):
        return []
    op = msg.get("op")
    if op == "error":
        raise ConnectionError(f"PolyBolt error {msg.get('code')} on {msg.get('channel', '-')}")
    if op or msg.get("snapshot"):
        return []  # acknowledgements, and history snapshots without symbols
    channel = msg.get("channel")
    if channel not in (SPOT, TWAP):
        return []
    payload = msg.get("payload") or {}
    asset = symbols.get(str(payload.get("symbol", "")).lower())
    if asset is None:
        return []
    source = payload.get("source") or "chainlink"
    venue = source if channel == SPOT else f"{source}-twap"
    return [
        PriceTick(
            venue=venue,
            kind="oracle" if channel == SPOT else "twap",
            asset=asset,
            ts_exch_ns=ms_to_ns(payload.get("timestamp")),
            ts_recv_ns=ts_recv_ns,
            price=float(payload.get("full_accuracy_value") or payload["value"]),
        )
    ]
