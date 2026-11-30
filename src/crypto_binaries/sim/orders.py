"""Orders and fills used by the fill simulator (and, later, by live execution)."""

from __future__ import annotations

from dataclasses import dataclass

BUY = "buy"
SELL = "sell"
TAKER = "taker"  # immediate-or-cancel: take what is there at or better than the limit, cancel the rest
MAKER = "maker"  # post-only: rest in the book at the limit; rejected if it would trade immediately

# Order lifecycle.
PENDING = "pending"  # sent, not yet at the exchange (inside the order delay)
RESTING = "resting"  # a maker order waiting in the book
FILLED = "filled"
CANCELLED = "cancelled"  # by the strategy, or the unfilled rest of a taker order
REJECTED = "rejected"

_EPS = 1e-9


@dataclass
class Order:
    id: int
    token: str  # outcome token id
    slug: str  # event the token belongs to
    side: str  # BUY | SELL
    price: float  # limit price in $ per share, 0 < price < 1
    size: float  # shares
    kind: str  # TAKER | MAKER
    created_ns: int  # when the strategy decided
    arrive_ns: int  # when it reaches the exchange (created + order delay)
    tag: str = ""  # free text from the strategy, carried onto fills
    status: str = PENDING
    filled: float = 0.0
    queue_ahead: float = 0.0  # maker only: shares ahead of us at our price
    reason: str = ""  # why it was rejected or cancelled

    @property
    def remaining(self) -> float:
        return max(self.size - self.filled, 0.0)

    @property
    def done(self) -> bool:
        return self.status in (FILLED, CANCELLED, REJECTED)

    @property
    def book_side(self) -> str:
        """The side of the book this order rests on: bids for buys, asks for sells."""
        return "bid" if self.side == BUY else "ask"

    def is_complete(self) -> bool:
        return self.remaining <= _EPS


@dataclass(frozen=True)
class Fill:
    order_id: int
    token: str
    slug: str
    side: str
    price: float
    size: float
    fee: float  # $ paid (negative = rebate received)
    liquidity: str  # TAKER | MAKER
    ts_ns: int
    tag: str = ""

    @property
    def notional(self) -> float:
        return self.price * self.size
