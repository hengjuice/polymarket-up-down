"""Where is Chainlink right now? An estimate from faster exchange prices.

Chainlink's price reaches us about 1.5 s after the fact, while exchange quotes
arrive within 0.1-0.5 s. ``OracleNowcast`` turns the exchanges' latest quotes
into an estimate of the Chainlink price at this moment:

1. For every Chainlink tick, compare it with each venue's quote from about 1 s
   before the tick's own timestamp (Chainlink is smoothed, so it trails the
   exchanges slightly). The log difference is that venue's *offset*: USD vs
   USDT, perp vs spot, and so on. It is averaged with a 60 s half-life.
2. The estimate from a venue is its latest quote plus its offset.
3. Venues are combined with weights ``1 / error^2``, where the error is how far
   the venue's offset has recently been from predicting Chainlink. A venue that
   tracks Chainlink badly therefore counts for little, and a newly added venue
   needs no tuning.

There is no guessing when data is missing: with no fresh venue, or no recent
Chainlink tick to anchor to, the estimate is NaN.
"""

from __future__ import annotations

import math
from collections import deque
from dataclasses import dataclass, field

_NS = 1_000_000_000

ORACLE_DELAY_S = 1.0  # Chainlink at time T looks most like the exchanges at about T - 1 s
HALFLIFE_S = 60.0
MAX_QUOTE_AGE_S = 10.0  # a venue silent for longer is ignored
MAX_ORACLE_AGE_S = 15.0  # without Chainlink ticks for longer, the offsets are not trusted
MIN_SAMPLES = 30
_KEEP_S = 30  # quote history kept for matching late Chainlink ticks
_SPACING_NS = _NS // 10  # at most ten stored quotes a second per venue
_ERROR_FLOOR = 1e-10  # (0.1 basis points)^2


@dataclass
class _Venue:
    quote: float = math.nan  # latest log price
    recv_ns: int = 0
    history: deque[tuple[int, float]] = field(default_factory=deque)  # (venue time, log price)
    offset: float = math.nan
    error: float = math.nan  # average squared miss
    samples: int = 0

    def at(self, ts_ns: int) -> float:
        """The log price in force at ``ts_ns``, or NaN if there was no recent quote."""
        for t, value in reversed(self.history):
            if t <= ts_ns:
                return value if ts_ns - t <= MAX_QUOTE_AGE_S * _NS else math.nan
        return math.nan


class OracleNowcast:
    """One asset's estimate of the current Chainlink price."""

    def __init__(self, halflife_s: float = HALFLIFE_S, min_samples: int = MIN_SAMPLES) -> None:
        self.halflife_s = halflife_s
        self.min_samples = min_samples
        self.venues: dict[str, _Venue] = {}
        self._oracle_ts_ns = 0
        self._oracle_recv_ns = 0

    def on_quote(self, venue: str, price: float, ts_exch_ns: int, ts_recv_ns: int) -> None:
        if not price > 0.0:
            return
        v = self.venues.get(venue)
        if v is None:
            v = self.venues[venue] = _Venue()
        v.quote, v.recv_ns = math.log(price), ts_recv_ns
        ts = ts_exch_ns or ts_recv_ns
        if v.history and ts - v.history[-1][0] < _SPACING_NS:
            return
        v.history.append((ts, v.quote))
        while v.history[0][0] < ts - _KEEP_S * _NS:
            v.history.popleft()

    def on_oracle(self, price: float, ts_oracle_ns: int, ts_recv_ns: int) -> None:
        if not price > 0.0 or ts_oracle_ns <= self._oracle_ts_ns:
            return
        gap_s = (ts_oracle_ns - self._oracle_ts_ns) / 1e9 if self._oracle_ts_ns else 0.0
        self._oracle_ts_ns, self._oracle_recv_ns = ts_oracle_ns, ts_recv_ns
        decay = 0.5 ** (gap_s / self.halflife_s)
        log_price = math.log(price)
        for v in self.venues.values():
            quote = v.at(ts_oracle_ns - int(ORACLE_DELAY_S * _NS))
            if math.isnan(quote):
                continue
            seen = log_price - quote
            if v.samples == 0:
                v.offset = seen
            else:
                miss = seen - v.offset
                v.offset += (1.0 - decay) * miss
                v.error = miss * miss if v.samples == 1 else decay * v.error + (1.0 - decay) * miss * miss
            v.samples += 1

    def price(self, now_ns: int) -> float:
        """Estimated Chainlink price at ``now_ns``; NaN if it cannot be estimated."""
        if now_ns - self._oracle_recv_ns > MAX_ORACLE_AGE_S * _NS:
            return math.nan
        total = weights = 0.0
        for v in self.venues.values():
            if v.samples < self.min_samples or now_ns - v.recv_ns > MAX_QUOTE_AGE_S * _NS:
                continue
            w = 1.0 / (v.error + _ERROR_FLOOR)
            total += w * (v.quote + v.offset)
            weights += w
        return math.exp(total / weights) if weights else math.nan
