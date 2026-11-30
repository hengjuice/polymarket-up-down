"""Market registry: keeps the right binary events open across every series.

For each series (e.g. ``btc-5m``) it keeps the current window and the next
``lookahead`` windows open. Opening an event publishes its ``MarketMeta`` and
calls ``on_open`` (the recorder uses this to start that event's order-book
connection). Shortly after an event ends it is closed and moved to a pending
set that polls Gamma until the final outcome is published.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

import httpx

from crypto_binaries.bus import Bus
from crypto_binaries.events import FeedStatus, MarketMeta
from crypto_binaries.markets.gamma import (
    DURATION_S,
    event_slug,
    fetch_event,
    parse_market_meta,
    parse_resolution,
    window_start,
)

log = logging.getLogger(__name__)

MarketCallback = Callable[[MarketMeta], Awaitable[None]]


@dataclass(frozen=True)
class SeriesSpec:
    asset: str  # "btc"
    duration: str  # "5m"

    @property
    def key(self) -> str:
        return f"{self.asset}-{self.duration}"

    @property
    def duration_s(self) -> int:
        return DURATION_S[self.duration]

    @classmethod
    def parse(cls, text: str) -> SeriesSpec:
        asset, sep, duration = text.strip().lower().partition("-")
        if not sep or not asset or duration not in DURATION_S:
            raise ValueError(
                f"bad series {text!r}; expected ASSET-DURATION with duration in {sorted(DURATION_S)}"
            )
        return cls(asset=asset, duration=duration)


class MarketRegistry:
    def __init__(
        self,
        bus: Bus,
        series: list[SeriesSpec],
        *,
        on_open: MarketCallback,
        on_close: MarketCallback,
        lookahead: int = 1,
        linger_s: float = 15.0,
        poll_s: float = 2.0,
        retry_s: float = 5.0,
        resolution_poll_s: float = 15.0,
        resolution_timeout_s: float = 3600.0,
    ) -> None:
        self.bus = bus
        self.series = series
        self._on_open = on_open
        self._on_close = on_close
        self.lookahead = lookahead
        self.linger_s = linger_s
        self.poll_s = poll_s
        self.retry_s = retry_s
        self.resolution_poll_s = resolution_poll_s
        self.resolution_timeout_s = resolution_timeout_s

        self.active: dict[str, MarketMeta] = {}
        self.pending: dict[str, MarketMeta] = {}
        self.resolved: set[str] = set()
        self._last_try: dict[str, float] = {}

    async def run(self, stop: asyncio.Event) -> None:
        async with httpx.AsyncClient(timeout=10.0) as client:
            try:
                while not stop.is_set():
                    try:
                        await self.step(client, time.time())
                    except Exception:  # noqa: BLE001 - keep the registry alive
                        log.exception("registry step failed")
                    with contextlib.suppress(asyncio.TimeoutError):
                        await asyncio.wait_for(stop.wait(), timeout=self.poll_s)
            finally:
                await asyncio.gather(
                    *(self._on_close(meta) for meta in self.active.values()),
                    return_exceptions=True,
                )
                self.active.clear()

    async def step(self, client: httpx.AsyncClient, now: float) -> None:
        await self._discover(client, now)
        await self._retire(now)
        await self._resolve(client, now)

    async def _discover(self, client: httpx.AsyncClient, now: float) -> None:
        for spec in self.series:
            base = window_start(now, spec.duration_s)
            for k in range(self.lookahead + 1):
                start = base + k * spec.duration_s
                slug = event_slug(spec.asset, spec.duration, start)
                if slug in self.active or slug in self.pending or slug in self.resolved:
                    continue
                if now - self._last_try.get(slug, 0.0) < self.retry_s:
                    continue
                self._last_try[slug] = now
                try:
                    event = await fetch_event(client, slug)
                except httpx.HTTPError as exc:
                    log.warning("gamma fetch %s failed: %s", slug, exc)
                    continue
                if event is None:
                    log.debug("gamma: %s not listed yet", slug)
                    continue
                meta = parse_market_meta(
                    event,
                    series=spec.key,
                    asset=spec.asset,
                    duration_s=spec.duration_s,
                    ts_recv_ns=time.time_ns(),
                )
                if meta is None:
                    log.warning("gamma: could not parse %s", slug)
                    continue
                if meta.end_ns <= now * 1e9:
                    continue  # already over (e.g. at startup); nothing to record
                self.active[slug] = meta
                self._last_try.pop(slug, None)
                self.bus.publish(meta)
                log.info("opened %s (starts in %+.0fs)", slug, meta.start_ns / 1e9 - now)
                await self._on_open(meta)

    async def _retire(self, now: float) -> None:
        now_ns = now * 1e9
        for slug, meta in list(self.active.items()):
            if now_ns > meta.end_ns + self.linger_s * 1e9:
                del self.active[slug]
                self.pending[slug] = meta
                log.info("closed %s; awaiting resolution", slug)
                await self._on_close(meta)

    async def _resolve(self, client: httpx.AsyncClient, now: float) -> None:
        for slug, meta in list(self.pending.items()):
            if now - self._last_try.get(slug, 0.0) < self.resolution_poll_s:
                continue
            self._last_try[slug] = now
            try:
                event = await fetch_event(client, slug)
            except httpx.HTTPError as exc:
                log.warning("gamma resolution fetch %s failed: %s", slug, exc)
                continue
            res = (
                parse_resolution(event, end_ns=meta.end_ns, ts_recv_ns=time.time_ns())
                if event
                else None
            )
            if res is not None:
                self.bus.publish(res)
                del self.pending[slug]
                self._last_try.pop(slug, None)
                self.resolved.add(slug)
                winner = "UP" if res.up_price == 1.0 else "DOWN"
                log.info("resolved %s -> %s (%.0fs after end)", slug, winner, now - meta.end_ns / 1e9)
            elif now - meta.end_ns / 1e9 > self.resolution_timeout_s:
                del self.pending[slug]
                self._last_try.pop(slug, None)
                self.bus.publish(
                    FeedStatus(
                        venue="gamma",
                        name=slug,
                        status="unresolved",
                        detail=f"no resolution after {self.resolution_timeout_s:.0f}s",
                        ts_recv_ns=time.time_ns(),
                    )
                )
