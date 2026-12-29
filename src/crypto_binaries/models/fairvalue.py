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
- ``PriceTick`` from every exchange feed: used by v4 to estimate where
  Chainlink is right now (``models/nowcast.py``).
- The shared ``BookStore``: UP-token best bid and ask.

Strikes, both captured when the first Chainlink tick stamped at or after the
window start arrives, and only if a tick stamped *before* the start was seen
first (a window the recorder joined late is skipped, not given a guess):

- ``point``: that first tick's price. Used by v1 and v2.
- ``twap60``: the average of the ticks stamped in the 60 s up to and
  including the start, which is how TWAP-rule markets actually settle (it
  reproduced 68 of 69 recorded outcomes on 2026-12-01). Requires at least
  45 ticks in that minute. Used by v3 for TWAP-rule markets; point-rule
  markets keep the point strike.

Current price: v1-v3 use the last Chainlink tick, which is about 1.5 s old. v4
uses the estimate from exchange prices, and emits nothing when there is no
estimate; it never falls back to the older price.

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

from crypto_binaries.marketdata.book import BookStore
from crypto_binaries.core.bus import Bus
from crypto_binaries.core.events import MarketMeta, Prediction, PriceTick
from crypto_binaries.models.nowcast import OracleNowcast
from crypto_binaries.models.pricing import EwmaVol, digital_up_prob

_NS = 1_000_000_000


POINT = "point"
TWAP60 = "twap60"
ORACLE = "oracle"
NOWCAST = "nowcast"
_EXCHANGE_KINDS = ("spot", "perp")


@dataclass(frozen=True)
class ModelSpec:
    """One variant of the lognormal digital model: a vol estimate, a strike rule and a price source."""

    id: str
    vol_halflife_s: float
    vol_horizon_s: float  # 0 = consecutive 1 s returns; >0 = overlapping returns over this horizon
    strike_rule: str = POINT  # POINT | TWAP60 (TWAP60 applies to TWAP-rule markets only)
    price: str = ORACLE  # ORACLE = last Chainlink tick | NOWCAST = estimated from exchange prices


MODELS: tuple[ModelSpec, ...] = (
    # Baseline: EWMA of 1 s Chainlink returns. Overconfident, because the
    # Chainlink series is smoothed.
    ModelSpec("lognormal-v1", vol_halflife_s=300.0, vol_horizon_s=0.0),
    # Overlapping 30 s returns capture the smoothing; a longer half-life
    # offsets the extra noise from overlapping returns.
    ModelSpec("lognormal-v2", vol_halflife_s=600.0, vol_horizon_s=30.0),
    # v2's volatility with the strike markets actually settle against: the
    # 60 s Chainlink average before the window opens.
    ModelSpec("lognormal-v3", vol_halflife_s=600.0, vol_horizon_s=30.0, strike_rule=TWAP60),
    # v3 with an up-to-date price: where the exchanges say Chainlink is now,
    # instead of the last tick, which is ~1.5 s old.
    ModelSpec("lognormal-v4", vol_halflife_s=600.0, vol_horizon_s=30.0, strike_rule=TWAP60, price=NOWCAST),
)

_MIN_STRIKE_TICKS_PER_S = 0.75  # TWAP strike needs >= 75% of the expected 1 Hz ticks


@dataclass
class _Asset:
    vols: dict[str, EwmaVol]
    nowcast: OracleNowcast = field(default_factory=OracleNowcast)
    price: float = math.nan
    ts_ns: int = 0
    history: deque[tuple[int, float]] = field(default_factory=lambda: deque(maxlen=3600))


@dataclass
class _Market:
    meta: MarketMeta
    strike: float = math.nan  # point strike
    strike_ts_ns: int = 0
    strike_twap: float = math.nan  # 60 s average before the start
    saw_pre_start: bool = False

    def strike_for(self, spec: ModelSpec) -> tuple[float, int]:
        """The strike a model uses for this market, and the oracle time it is stamped with."""
        if spec.strike_rule == TWAP60 and self.meta.settle_rule == "twap":
            return self.strike_twap, self.meta.start_ns
        return self.strike, self.strike_ts_ns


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
        self._needs_nowcast = any(m.price == NOWCAST for m in models)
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
        if tick.kind in _EXCHANGE_KINDS:
            if self._needs_nowcast:
                mid = (tick.bid + tick.ask) / 2.0
                price = tick.price if math.isnan(mid) else mid
                self._asset(tick.asset).nowcast.on_quote(tick.venue, price, tick.ts_exch_ns, tick.ts_recv_ns)
            return
        if tick.venue != "chainlink" or not tick.ts_exch_ns or not tick.price > 0.0:
            return
        asset = self._asset(tick.asset)
        if tick.ts_exch_ns <= asset.ts_ns:
            return  # duplicate or out-of-order oracle tick
        for vol in asset.vols.values():
            vol.update(tick.ts_exch_ns, tick.price)
        if self._needs_nowcast:
            asset.nowcast.on_oracle(tick.price, tick.ts_exch_ns, tick.ts_recv_ns)
        asset.price, asset.ts_ns = tick.price, tick.ts_exch_ns
        asset.history.append((tick.ts_exch_ns, tick.price))
        for m in self.markets.values():
            if m.meta.asset != tick.asset or not math.isnan(m.strike):
                continue
            if tick.ts_exch_ns < m.meta.start_ns:
                m.saw_pre_start = True
            elif m.saw_pre_start:
                m.strike, m.strike_ts_ns = tick.price, tick.ts_exch_ns
                m.strike_twap = self._twap_strike(m.meta, asset)

    def _asset(self, name: str) -> _Asset:
        asset = self.assets.get(name)
        if asset is None:
            asset = self.assets[name] = _Asset(
                vols={
                    m.id: EwmaVol(halflife_s=m.vol_halflife_s, horizon_s=m.vol_horizon_s)
                    for m in self.models
                }
            )
        return asset

    def _twap_strike(self, meta: MarketMeta, asset: _Asset) -> float:
        window_s = meta.twap_lookback_s if meta.twap_lookback_s > 0 else self.default_twap_s
        lo = meta.start_ns - window_s * _NS
        inside = [p for ts, p in asset.history if lo <= ts <= meta.start_ns]
        if len(inside) < _MIN_STRIKE_TICKS_PER_S * window_s:
            return math.nan
        return sum(inside) / len(inside)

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
            nowcast = asset.nowcast.price(now_ns) if self._needs_nowcast else math.nan
            for spec in self.models:
                vol = asset.vols[spec.id]
                spot, spot_ts = (nowcast, now_ns) if spec.price == NOWCAST else (asset.price, asset.ts_ns)
                strike, strike_ts = m.strike_for(spec)
                if vol.samples >= self.min_vol_samples and not math.isnan(strike) and not math.isnan(spot):
                    out.append(self._price(spec, vol.sigma, strike, strike_ts, spot, spot_ts, m, asset, now_ns))
        return out

    def _price(
        self,
        spec: ModelSpec,
        sigma: float,
        strike: float,
        strike_ts: int,
        spot: float,
        spot_ts: int,
        m: _Market,
        asset: _Asset,
        now_ns: int,
    ) -> Prediction:
        meta = m.meta
        tau = (meta.end_ns - now_ns) / _NS
        window_s = meta.twap_lookback_s if meta.twap_lookback_s > 0 else self.default_twap_s
        realized = math.nan
        if tau < window_s:
            window_start = meta.end_ns - window_s * _NS
            inside = [p for ts, p in asset.history if window_start <= ts <= now_ns]
            realized = sum(inside) / len(inside) if inside else spot
            if spec.price == NOWCAST and inside:
                # Seconds the last tick does not cover yet: halfway between it and the estimate.
                elapsed = (now_ns - window_start) / _NS
                missing = min((now_ns - asset.ts_ns) / _NS, elapsed)
                realized += (missing / elapsed) * ((asset.price + spot) / 2.0 - realized)
        p_point = digital_up_prob(spot, strike, sigma, tau)
        p_twap = digital_up_prob(
            spot,
            strike,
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
            model=spec.id,
            slug=meta.slug,
            series=meta.series,
            asset=meta.asset,
            settle_rule=meta.settle_rule,
            ts_recv_ns=now_ns,
            tau_s=tau,
            strike=strike,
            strike_ts_ns=strike_ts,
            spot=spot,
            spot_ts_ns=spot_ts,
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
