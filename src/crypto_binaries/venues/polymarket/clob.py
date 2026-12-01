"""Polymarket CLOB market-channel feed: full order book plus trades for one event.

One connection per event (its UP and DOWN tokens). The registry opens the
next event's connection before the current one ends, so rollovers never
leave a gap and each connection's subscription stays fixed.

Message types handled (observed 2026-11-28):

- ``book``: full snapshot for one token -> a ``clear`` row plus ``level`` rows.
- ``price_change``: ``price_changes: [{asset_id, price, size, side, best_bid,
  best_ask, hash}]`` -> ``delta`` rows. ``side`` BUY = bid, SELL = ask.
  The older single-asset form ``{asset_id, changes: [...]}`` is also accepted.
- ``last_trade_price`` -> ``Trade``.
- ``best_bid_ask`` is redundant with the book and dropped.
- Anything else (``tick_size_change``, ``market_resolved``, new types) is kept
  verbatim as ``RawMessage`` so it can be inspected and parsed later.
"""

from __future__ import annotations

import json
import math
from typing import Any

import msgspec

from crypto_binaries.core.bus import Bus
from crypto_binaries.core.events import BookEvent, MarketMeta, RawMessage, Trade
from crypto_binaries.venues.base import WsFeed
from crypto_binaries.core.timeutil import ms_to_ns

CLOB_WS_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"

_DROP = {"best_bid_ask"}
_SIDE = {"BUY": "bid", "SELL": "ask", "buy": "bid", "sell": "ask"}
_encode = msgspec.json.Encoder().encode


class PolymarketMarketFeed(WsFeed):
    venue = "polymarket"
    ping_payload = "PING"
    ping_interval_s = 10.0
    # Events listed ahead of their start can be quiet; a stale reconnect just
    # re-snapshots the book, so err on the long side.
    stale_after_s = 60.0

    def __init__(self, bus: Bus, meta: MarketMeta, url: str = CLOB_WS_URL) -> None:
        super().__init__(bus, url, name=f"polymarket:{meta.slug}")
        self.meta = meta

    def subscribe_messages(self) -> list[str]:
        return [
            json.dumps(
                {
                    "assets_ids": [self.meta.up_token, self.meta.down_token],
                    "type": "market",
                    "custom_feature_enabled": True,
                }
            )
        ]

    def parse(self, msg: Any, ts_recv_ns: int) -> list[Any]:
        return parse_polymarket(msg, ts_recv_ns)


def parse_polymarket(msg: Any, ts_recv_ns: int) -> list[Any]:
    if isinstance(msg, list):
        out: list[Any] = []
        for item in msg:
            out.extend(parse_polymarket(item, ts_recv_ns))
        return out
    if not isinstance(msg, dict):
        return []

    event_type = str(msg.get("event_type") or "")
    ts_exch = ms_to_ns(msg.get("timestamp"))
    market = str(msg.get("market") or "")

    if event_type == "book" or (not event_type and "bids" in msg and "asks" in msg):
        return _snapshot(msg, market, ts_exch, ts_recv_ns)
    if event_type == "price_change":
        return _deltas(msg, market, ts_exch, ts_recv_ns)
    if event_type == "last_trade_price":
        return [
            Trade(
                venue="polymarket",
                kind="binary",
                asset=str(msg.get("asset_id") or ""),
                ts_exch_ns=ts_exch,
                ts_recv_ns=ts_recv_ns,
                price=float(msg["price"]),
                size=float(msg.get("size") or 0.0),
                side=str(msg.get("side") or "").lower(),
                trade_id=str(msg.get("transaction_hash") or msg.get("hash") or ""),
            )
        ]
    if event_type in _DROP:
        return []
    return [
        RawMessage(
            venue="polymarket",
            event_type=event_type or "unknown",
            ts_recv_ns=ts_recv_ns,
            payload=_encode(msg).decode(),
        )
    ]


def _snapshot(msg: dict, market: str, ts_exch: int, ts_recv: int) -> list[BookEvent]:
    asset_id = str(msg.get("asset_id") or "")
    bids = [(float(l["price"]), float(l["size"])) for l in msg.get("bids") or ()]
    asks = [(float(l["price"]), float(l["size"])) for l in msg.get("asks") or ()]
    best_bid = max((p for p, s in bids if s > 0), default=math.nan)
    best_ask = min((p for p, s in asks if s > 0), default=math.nan)
    rows = [
        BookEvent(
            market=market,
            asset_id=asset_id,
            ts_exch_ns=ts_exch,
            ts_recv_ns=ts_recv,
            action="clear",
            side="",
            price=math.nan,
            size=0.0,
            best_bid=best_bid,
            best_ask=best_ask,
        )
    ]
    for side, levels in (("bid", bids), ("ask", asks)):
        for price, size in levels:
            rows.append(
                BookEvent(
                    market=market,
                    asset_id=asset_id,
                    ts_exch_ns=ts_exch,
                    ts_recv_ns=ts_recv,
                    action="level",
                    side=side,
                    price=price,
                    size=size,
                    best_bid=best_bid,
                    best_ask=best_ask,
                )
            )
    return rows


def _deltas(msg: dict, market: str, ts_exch: int, ts_recv: int) -> list[BookEvent]:
    changes = msg.get("price_changes")
    if changes is None:  # older single-asset form
        changes = [dict(c, asset_id=msg.get("asset_id")) for c in msg.get("changes") or ()]
    rows = []
    for c in changes:
        rows.append(
            BookEvent(
                market=market,
                asset_id=str(c.get("asset_id") or ""),
                ts_exch_ns=ts_exch,
                ts_recv_ns=ts_recv,
                action="delta",
                side=_SIDE[c["side"]],
                price=float(c["price"]),
                size=float(c["size"]),
                best_bid=_f(c.get("best_bid")),
                best_ask=_f(c.get("best_ask")),
            )
        )
    return rows


def _f(value: Any) -> float:
    if value is None or value == "":
        return math.nan
    return float(value)
