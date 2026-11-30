"""Live fair-value predictor: prices every running up/down event and logs it.

For each event whose window has started, every ``every_s`` seconds it emits one
``Prediction`` per model variant (``MODELS``, all priced at the same instant so
the calibration report can compare them row for row) with P(UP) under both
settlement hypotheses
(point price and TWAP) next to the UP token's best bid and ask at that moment.
Joined with recorded resolutions, these rows give the calibration report
(``cbin calibrate``).

Inputs, all from the bus:

- ``MarketMeta``: window start/end, TWAP lookback, settlement rule.
- ``PriceTick`` from Chainlink: the settlement source. Drives the strike, the
  spot and a per-asset EWMA volatility.
- The shared ``BookStore``: UP-token best bid and ask.

Strike rule: the first Chainlink tick stamped at or after the window start,
and only if a tick stamped *before* the start was seen first. If the recorder
joins a window late, that window is skipped rather than given a guessed
strike.

Times: ``tau`` uses the local clock, while oracle prices carry oracle
timestamps. Local clock skew therefore shifts ``tau`` by the skew; keep NTP on.
"""

from __future__ import annotations

import asyncio
import contextlib
import math
import time
from collections import deque
from dataclasses import dataclass, field

from crypto_binaries.book import BookStore
from crypto_binaries.bus import Bus
from crypto_binaries.events import MarketMeta, Prediction, PriceTick
from crypto_binaries.pricing import EwmaVol, digital_up_prob

_NS = 1_000_000_000


@dataclass(frozen=True)
class ModelSpec:
    """One variant of the lognormal digital model. Only the vol estimate differs."""

    id: str
    vol_halflife_s: float
    vol_horizon_s: float  # 0 = consecutive 1 s returns; >0 = overlapping returns over this horizon


MODELS: tuple[ModelSpec, ...] = (
    # Baseline: EWMA of 1 s Chainlink returns. Overconfident, because the
    # Chainlink series is smoothed (README, 2026-11-30).
    ModelSpec("lognormal-v1", vol_halflife_s=300.0, vol_horizon_s=0.0),
    # Overlapping 30 s returns capture the smoothing; a longer half-life
    # offsets the extra noise from overlapping returns.
    ModelSpec("lognormal-v2", vol_halflife_s=600.0, vol_horizon_s=30.0),
)


@dataclass
class _Asset:
    vols: dict[str, EwmaVol]
    price: float = math.nan
    ts_ns: int = 0
    history: deque[tuple[int, float]] = field(default_factory=lambda: deque(maxlen=3600))


@dataclass
class _Market:
    meta: MarketMeta
    strike: float = math.nan
    strike_ts_ns: int = 0
    saw_pre_start: bool = False


class FairValuePredictor:
    def __init__(
        self,
        bus: Bus,
        books: BookStore,
        *,
        every_s: float = 5.0,
        models: tuple[ModelSpec, ...] = MODELS,
        min_vol_samples: int = 60,
        default_twap_s: int = 60,
    ) -> None:
        self.bus = bus
        self.books = books
        self.every_s = every_s
        self.models = models
        self.min_vol_samples = min_vol_samples
        self.default_twap_s = default_twap_s
        self.assets: dict[str, _Asset] = {}
        self.markets: dict[str, _Market] = {}
        self.emitted = 0
        bus.subscribe(self._on_market, MarketMeta)
        bus.subscribe(self._on_price, PriceTick)

    # ---- bus handlers (cheap) -------------------------------------------

    def _on_market(self, meta: MarketMeta) -> None:
        self.markets.setdefault(meta.slug, _Market(meta=meta))

    def _on_price(self, tick: PriceTick) -> None:
        if tick.venue != "chainlink" or not tick.ts_exch_ns or not tick.price > 0.0:
            return
        asset = self.assets.get(tick.asset)
        if asset is None:
            asset = self.assets[tick.asset] = _Asset(
                vols={
                    m.id: EwmaVol(halflife_s=m.vol_halflife_s, horizon_s=m.vol_horizon_s)
                    for m in self.models
                }
            )
        if tick.ts_exch_ns <= asset.ts_ns:
            return  # duplicate or out-of-order oracle tick
        for vol in asset.vols.values():
            vol.update(tick.ts_exch_ns, tick.price)
        asset.price, asset.ts_ns = tick.price, tick.ts_exch_ns
        asset.history.append((tick.ts_exch_ns, tick.price))
        for m in self.markets.values():
            if m.meta.asset != tick.asset or not math.isnan(m.strike):
                continue
            if tick.ts_exch_ns < m.meta.start_ns:
                m.saw_pre_start = True
            elif m.saw_pre_start:
                m.strike, m.strike_ts_ns = tick.price, tick.ts_exch_ns

    # ---- prediction -----------------------------------------------------

    def predict(self, now_ns: int) -> list[Prediction]:
        out: list[Prediction] = []
        for slug, m in list(self.markets.items()):
            meta = m.meta
            if now_ns >= meta.end_ns:
                if now_ns >= meta.end_ns + 60 * _NS:
                    del self.markets[slug]
                continue
            if now_ns < meta.start_ns or math.isnan(m.strike):
                continue
            asset = self.assets.get(meta.asset)
            if asset is None:
                continue
            for spec in self.models:
                vol = asset.vols[spec.id]
                if vol.samples >= self.min_vol_samples:
                    out.append(self._price(spec.id, vol.sigma, m, asset, now_ns))
        return out

    def _price(self, model_id: str, sigma: float, m: _Market, asset: _Asset, now_ns: int) -> Prediction:
        meta = m.meta
        tau = (meta.end_ns - now_ns) / _NS
        window_s = meta.twap_lookback_s if meta.twap_lookback_s > 0 else self.default_twap_s
        realized = math.nan
        if tau < window_s:
            window_start = meta.end_ns - window_s * _NS
            inside = [p for ts, p in asset.history if window_start <= ts <= now_ns]
            realized = sum(inside) / len(inside) if inside else asset.price
        p_point = digital_up_prob(asset.price, m.strike, sigma, tau)
        p_twap = digital_up_prob(
            asset.price,
            m.strike,
            sigma,
            tau,
            twap_s=window_s,
            realized_avg=None if math.isnan(realized) else realized,
        )
        book = self.books.books.get(meta.up_token)
        bid = book.best_bid() if book else math.nan
        ask = book.best_ask() if book else math.nan
        mid = (bid + ask) / 2.0 if not (math.isnan(bid) or math.isnan(ask)) else math.nan
        return Prediction(
            model=model_id,
            slug=meta.slug,
            series=meta.series,
            asset=meta.asset,
            settle_rule=meta.settle_rule,
            ts_recv_ns=now_ns,
            tau_s=tau,
            strike=m.strike,
            strike_ts_ns=m.strike_ts_ns,
            spot=asset.price,
            spot_ts_ns=asset.ts_ns,
            sigma=sigma,
            twap_window_s=window_s,
            realized_avg=realized,
            p_point=p_point,
            p_twap=p_twap,
            up_bid=bid,
            up_ask=ask,
            up_mid=mid,
        )

    async def run(self, stop: asyncio.Event) -> None:
        while not stop.is_set():
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=self.every_s)
            if stop.is_set():
                break
            for prediction in self.predict(time.time_ns()):
                self.emitted += 1
                self.bus.publish(prediction)
