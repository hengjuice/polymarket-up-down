"""Normalized event schema shared by every feed, the recorder and (later) strategies.

Every event carries integer-nanosecond Unix timestamps:

- ``ts_exch_ns``: when the venue says the event happened (0 if the venue gives none).
- ``ts_recv_ns``: when this process received the message, from the local clock.

``ts_recv_ns - ts_exch_ns`` is feed latency plus clock skew, so keep the local
clock NTP-synced if you want those numbers to mean anything.

Each struct maps to one recorder table (``TABLE``). Fields are flat scalars so
they map straight onto Parquet columns; missing floats are NaN, not None.

Note: no ``from __future__ import annotations`` here, so msgspec and the
recorder can read the real field types.
"""

import math
from typing import ClassVar

import msgspec

NAN = math.nan


class PriceTick(msgspec.Struct, frozen=True):
    """Last price and/or top of book for an underlying (oracle, spot or perp)."""

    TABLE: ClassVar[str] = "prices"

    venue: str  # "chainlink", "binance", "coinbase", "hyperliquid"
    kind: str  # "oracle" | "spot" | "perp"
    asset: str  # "BTC", "ETH", ...
    ts_exch_ns: int
    ts_recv_ns: int
    price: float = NAN
    bid: float = NAN
    ask: float = NAN
    bid_size: float = NAN
    ask_size: float = NAN


class Trade(msgspec.Struct, frozen=True):
    """A single print. For Polymarket, ``asset`` is the outcome token id."""

    TABLE: ClassVar[str] = "trades"

    venue: str
    kind: str  # "spot" | "perp" | "binary"
    asset: str
    ts_exch_ns: int
    ts_recv_ns: int
    price: float
    size: float
    side: str  # aggressor side as reported: "buy" | "sell" | "" if unknown
    trade_id: str = ""


class BookEvent(msgspec.Struct, frozen=True):
    """One Polymarket order-book row.

    A venue snapshot becomes one ``clear`` row followed by one ``level`` row per
    price level; an incremental update becomes a ``delta`` row. ``size`` is the
    new absolute resting size at ``price`` (0 removes the level), so replaying
    rows in order rebuilds the book exactly.
    """

    TABLE: ClassVar[str] = "book"

    market: str  # condition id
    asset_id: str  # outcome token id
    ts_exch_ns: int
    ts_recv_ns: int
    action: str  # "clear" | "level" | "delta"
    side: str  # "bid" | "ask" | "" (clear)
    price: float
    size: float
    best_bid: float = NAN  # as reported by the venue after this update
    best_ask: float = NAN


class MarketMeta(msgspec.Struct, frozen=True):
    """Static description of one binary event, captured when it is discovered."""

    TABLE: ClassVar[str] = "markets"

    slug: str
    series: str  # e.g. "btc-5m"
    asset: str
    duration_s: int
    condition_id: str
    up_token: str
    down_token: str
    start_ns: int
    end_ns: int
    tick_size: float
    min_size: float
    fee_rate: float
    fee_exponent: float
    fee_taker_only: bool
    fee_rebate_rate: float
    twap_enabled: bool
    twap_lookback_s: int
    resolution_source: str
    settle_rule: str  # "twap" | "point", read from the event's rules text
    ts_recv_ns: int


class Resolution(msgspec.Struct, frozen=True):
    """Final settlement of an event as reported by Gamma."""

    TABLE: ClassVar[str] = "resolutions"

    slug: str
    condition_id: str
    end_ns: int
    up_price: float
    down_price: float
    ts_recv_ns: int
    # Official settlement values from Gamma's eventMetadata (NaN when absent).
    price_to_beat: float = NAN  # the strike
    final_price: float = NAN


class Prediction(msgspec.Struct, frozen=True):
    """A model's P(UP) for one event at one moment, logged for calibration.

    Both settlement hypotheses are priced side by side (``p_point`` and
    ``p_twap``) so recorded resolutions can show which one the venue uses.
    The market's own view is captured from the UP token's book at the same
    moment, so the model can be scored against the market on identical events.
    """

    TABLE: ClassVar[str] = "predictions"

    model: str  # model id, e.g. "lognormal-v1"
    slug: str
    series: str
    asset: str
    settle_rule: str  # rule from the event's text: "twap" | "point"
    ts_recv_ns: int  # decision time (local clock)
    tau_s: float  # seconds to the end of the window
    strike: float  # Chainlink price at the window start
    strike_ts_ns: int  # oracle timestamp of the tick used as the strike
    spot: float  # price used: latest Chainlink tick, or v4's estimate of it now
    spot_ts_ns: int  # oracle timestamp of ``spot`` (v4: the decision time)
    sigma: float  # log-vol per sqrt-second
    twap_window_s: int
    realized_avg: float  # mean oracle price inside the TWAP window so far (NaN before it)
    p_point: float
    p_twap: float
    up_bid: float
    up_ask: float
    up_mid: float  # NaN unless both sides are quoted


class OrderEvent(msgspec.Struct, frozen=True):
    """A paper order in its final state (filled, cancelled or rejected)."""

    TABLE: ClassVar[str] = "orders"

    session: str  # start time of the paper session, e.g. "20261229T040000Z"
    strategy: str
    order_id: int  # unique within the session
    slug: str
    outcome: str  # "UP" | "DOWN"
    token: str
    side: str  # "buy" | "sell"
    kind: str  # "taker" | "maker"
    price: float  # limit price
    size: float
    filled: float
    status: str
    reason: str
    tag: str
    created_ns: int  # when the strategy decided
    ts_recv_ns: int  # when the order was done


class FillEvent(msgspec.Struct, frozen=True):
    """One simulated fill of a paper order."""

    TABLE: ClassVar[str] = "fills"

    session: str
    strategy: str
    order_id: int
    slug: str
    outcome: str
    token: str
    side: str
    price: float
    size: float
    fee: float
    liquidity: str
    tag: str
    ts_recv_ns: int


class FeedStatus(msgspec.Struct, frozen=True):
    """Connection lifecycle: connected / disconnected / stale / stopped / unresolved."""

    TABLE: ClassVar[str] = "feed_status"

    venue: str
    name: str
    status: str
    detail: str
    ts_recv_ns: int


class RawMessage(msgspec.Struct, frozen=True):
    """A message type we do not parse yet, kept verbatim so nothing is lost."""

    TABLE: ClassVar[str] = "raw"

    venue: str
    event_type: str
    ts_recv_ns: int
    payload: str


ALL_EVENT_TYPES: tuple[type, ...] = (
    PriceTick,
    Trade,
    BookEvent,
    MarketMeta,
    Resolution,
    Prediction,
    OrderEvent,
    FillEvent,
    FeedStatus,
    RawMessage,
)
