"""Shared WebSocket feed machinery: connect, subscribe, keepalive, stale watchdog, backoff.

Subclasses only describe the venue: its URL, its subscribe messages and a pure
``parse(msg, ts_recv_ns) -> list[event]`` function. Parsing is kept pure so it
can be unit-tested against captured payloads without a network.

A feed never silently switches to a different source. When it fails it
publishes a ``FeedStatus`` and reconnects to the same venue with backoff.
"""

from __future__ import annotations

import abc
import asyncio
import contextlib
import logging
import random
import time
from typing import Any

import msgspec
from websockets.asyncio.client import ClientConnection, connect

from crypto_binaries.core.bus import Bus
from crypto_binaries.core.events import FeedStatus

log = logging.getLogger(__name__)

_decode = msgspec.json.Decoder().decode
_CONTROL_FRAMES = {"", "PING", "PONG"}


class WsFeed(abc.ABC):
    venue: str = ""
    # Application-level keepalive text some venues require on top of WS pings.
    ping_payload: str | None = None
    ping_interval_s: float = 0.0
    # Reconnect if no message arrives for this long.
    stale_after_s: float = 30.0
    max_backoff_s: float = 30.0

    def __init__(self, bus: Bus, url: str, name: str | None = None) -> None:
        self.bus = bus
        self.url = url
        self.name = name or self.venue
        self.msg_count = 0
        self.parse_errors = 0
        self.connects = 0
        self.last_msg_ns = 0
        self.last_error = ""
        self._close_reason = ""

    # ---- venue-specific -------------------------------------------------

    @abc.abstractmethod
    def subscribe_messages(self) -> list[str]:
        """Text frames to send right after connecting."""

    @abc.abstractmethod
    def parse(self, msg: Any, ts_recv_ns: int) -> list[Any]:
        """Decoded JSON message -> normalized events. Must not do I/O."""

    async def handshake(self, ws: Any) -> None:
        """Run right after connecting. Default: send the subscribe frames."""
        for frame in self.subscribe_messages():
            await ws.send(frame)

    # ---- lifecycle ------------------------------------------------------

    async def run(self, stop: asyncio.Event) -> None:
        backoff = 0.5
        while not stop.is_set():
            try:
                await self._session(stop)
                backoff = 0.5
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - any failure -> reconnect
                if stop.is_set():
                    break  # errors while closing on shutdown are expected
                detail = f"{type(exc).__name__}: {exc}"
                self.last_error = self.last_error or detail
                self._status("disconnected", detail)
                log.warning("%s: %s; reconnecting", self.name, detail)
            if stop.is_set():
                break
            delay = backoff * (0.5 + random.random())
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=delay)
            backoff = min(backoff * 2.0, self.max_backoff_s)
        self._status("stopped")

    async def _session(self, stop: asyncio.Event) -> None:
        self._close_reason = ""
        async with connect(
            self.url,
            open_timeout=10,
            ping_interval=20,
            ping_timeout=20,
            close_timeout=2,
            max_size=None,
        ) as ws:
            await self.handshake(ws)
            self.connects += 1
            self.last_msg_ns = time.time_ns()
            self._status("connected")
            log.info("%s: connected (%s)", self.name, self.url[:80])
            guard = asyncio.create_task(self._guard(ws, stop))
            try:
                async for raw in ws:
                    ts = time.time_ns()
                    self.last_msg_ns = ts
                    self.msg_count += 1
                    self._handle(raw, ts)
            finally:
                guard.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await guard
        if not stop.is_set():
            raise ConnectionError(self._close_reason or "connection closed by peer")

    async def _guard(self, ws: ClientConnection, stop: asyncio.Event) -> None:
        """Send keepalives, enforce staleness, and close the socket on stop."""
        last_ping = time.monotonic()
        while True:
            await asyncio.sleep(0.5)
            if stop.is_set():
                self._close_reason = "stopped"
                await ws.close()
                return
            silence_s = (time.time_ns() - self.last_msg_ns) / 1e9
            if silence_s > self.stale_after_s:
                self._close_reason = f"stale: no message for {silence_s:.1f}s"
                self._status("stale", self._close_reason)
                await ws.close()
                return
            if self.ping_payload and time.monotonic() - last_ping >= self.ping_interval_s:
                last_ping = time.monotonic()
                await ws.send(self.ping_payload)

    def _handle(self, raw: str | bytes, ts_recv_ns: int) -> None:
        if len(raw) < 8:
            text = raw.decode() if isinstance(raw, bytes) else raw
            if text.strip().upper() in _CONTROL_FRAMES:
                return
        try:
            events = self.parse(_decode(raw), ts_recv_ns)
        except Exception as exc:  # noqa: BLE001 - count and keep going
            self.parse_errors += 1
            self.last_error = str(exc)
            if self.parse_errors <= 5 or self.parse_errors % 1000 == 0:
                log.warning("%s: parse error #%d: %s | %r", self.name, self.parse_errors, exc, raw[:200])
            return
        publish = self.bus.publish
        if events:
            self.last_error = ""
        for event in events:
            publish(event)

    def _status(self, status: str, detail: str = "") -> None:
        self.bus.publish(
            FeedStatus(
                venue=self.venue,
                name=self.name,
                status=status,
                detail=detail[:500],
                ts_recv_ns=time.time_ns(),
            )
        )
