"""Polymarket-style trading fees.

Gamma publishes a fee schedule per market, e.g. for BTC 5m on 2026-11-28:
``{"rate": 0.05, "exponent": 1, "takerOnly": true, "rebateRate": 0.2}``
(ETH 5m had rate 0.01).

The exact formula is not confirmed yet. This model uses the curve the
original take-home harness used, generalized by the exponent:

    taker fee = shares * rate * (p * (1 - p)) ** exponent

It is largest at p = 0.5 and falls toward zero near 0 and 1. Makers pay
nothing. Polymarket shares part of taker fees with makers as rebates from a
pool; that cannot be reproduced per fill, so it is off by default and, when
on, credited optimistically as ``rebate_rate`` of the equivalent taker fee.
Check this formula against real fills before trusting absolute P&L.
"""

from __future__ import annotations

import math
from dataclasses import dataclass

from crypto_binaries.core.events import MarketMeta


@dataclass(frozen=True)
class FeeModel:
    enabled: bool = True
    rate_override: float | None = None  # use this rate for every market instead of the published one
    maker_rebates: bool = False

    def rate(self, meta: MarketMeta | None) -> tuple[float, float]:
        """(rate, exponent) for a market; zero fees if unknown."""
        if not self.enabled:
            return 0.0, 1.0
        rate = self.rate_override
        if rate is None:
            rate = meta.fee_rate if meta is not None else 0.0
        exponent = meta.fee_exponent if meta is not None else 1.0
        if rate is None or math.isnan(rate):
            rate = 0.0
        if exponent is None or math.isnan(exponent):
            exponent = 1.0
        return rate, exponent

    def taker_fee(self, shares: float, price: float, meta: MarketMeta | None) -> float:
        rate, exponent = self.rate(meta)
        return shares * rate * (price * (1.0 - price)) ** exponent

    def maker_fee(self, shares: float, price: float, meta: MarketMeta | None) -> float:
        """Negative when a rebate is credited."""
        if not self.maker_rebates or meta is None:
            return 0.0
        rebate_rate = meta.fee_rebate_rate if not math.isnan(meta.fee_rebate_rate) else 0.0
        return -rebate_rate * self.taker_fee(shares, price, meta)
