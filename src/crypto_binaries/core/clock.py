"""Clocks: the one place time comes from.

Strategies, the predictor and the simulated exchange never sleep or read the
wall clock. They ask a ``Clock`` for the current time and to call them back
later. ``SimLoop`` implements it on a simulated clock for replays and
backtests; ``LiveClock`` implements it on wall time for paper trading.
"""

from __future__ import annotations

import asyncio
import heapq
import itertools
import logging
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from typing import Any, Protocol

from crypto_binaries.core.bus import Bus

log = logging.getLogger(__name__)

Item = tuple[int, int, Any]  # (ts_recv_ns, tie-break priority, event)


class Clock(Protocol):
    """What time-dependent code may use. Times are integer nanoseconds since the Unix epoch."""

    @property
    def now_ns(self) -> int: ...

    def call_at(self, at_ns: int, fn: Callable[[int], None]) -> None: ...

    def call_later(self, delay_s: float, fn: Callable[[int], None]) -> None: ...

    def every(self, interval_s: float, fn: Callable[[int], None]) -> None: ...


@dataclass(order=True)
class _Timer:
    at_ns: int
    seq: int
    fn: Callable[[int], None] = field(compare=False)


class SimLoop:
    """Drives a replay: publishes events in order and fires timers on a simulated clock.

    Ordering rule: at a given instant, events are delivered before timers due
    at that same instant, so a decision taken at time T sees everything that
    had arrived by T.
    """

    def __init__(self, bus: Bus) -> None:
        self.bus = bus
        self.now_ns = 0
        self.events = 0
        self._timers: list[_Timer] = []
        self._seq = itertools.count()
        self._recurring: list[tuple[float, Callable[[int], None]]] = []
        self._started = False

    def call_at(self, at_ns: int, fn: Callable[[int], None]) -> None:
        heapq.heappush(self._timers, _Timer(at_ns, next(self._seq), fn))

    def call_later(self, delay_s: float, fn: Callable[[int], None]) -> None:
        self.call_at(self.now_ns + int(delay_s * 1e9), fn)

    def every(self, interval_s: float, fn: Callable[[int], None]) -> None:
        """Call ``fn(now_ns)`` every ``interval_s`` of simulated time, starting one interval in."""
        step = int(interval_s * 1e9)
        if step <= 0:
            raise ValueError("interval must be positive")

        def tick(now_ns: int) -> None:
            fn(now_ns)
            self.call_at(now_ns + step, tick)

        if self._started:
            self.call_at(self.now_ns + step, tick)
        else:
            self._recurring.append((interval_s, tick))

    def run(self, items: Iterable[Item]) -> None:
        """Replay every item; timers due after the last event are not fired."""
        publish = self.bus.publish
        for ts, _, event in items:
            if not self._started:
                self._start(ts)
            self._fire_before(ts)
            self.now_ns = ts
            self.events += 1
            publish(event)
        self._fire_before(self.now_ns + 1)

    def _start(self, first_ts: int) -> None:
        self._started = True
        self.now_ns = first_ts
        for interval_s, tick in self._recurring:
            self.call_at(first_ts + int(interval_s * 1e9), tick)
        self._recurring.clear()

    def _fire_before(self, limit_ns: int) -> None:
        timers = self._timers
        while timers and timers[0].at_ns < limit_ns:
            timer = heapq.heappop(timers)
            self.now_ns = max(self.now_ns, timer.at_ns)
            timer.fn(timer.at_ns)


class LiveClock:
    """Wall time and asyncio timers. Create it inside a running event loop.

    Differences from ``SimLoop`` that come with real time: callbacks run a
    little late (asyncio's timer resolution, ~15 ms on Windows) and receive the
    actual time, not the planned one. A recurring callback that was held up,
    for example because the computer slept, skips the missed runs instead of
    firing them in a burst. A callback that raises is logged and does not stop
    its schedule.
    """

    _MAX_WAIT_S = 30.0  # re-check long waits, so clock corrections and sleep cannot shift them

    def __init__(self) -> None:
        self._loop = asyncio.get_running_loop()
        self._handles: dict[int, asyncio.TimerHandle] = {}
        self._ids = itertools.count()
        self._closed = False
        self.errors = 0

    @property
    def now_ns(self) -> int:
        return time.time_ns()

    def call_at(self, at_ns: int, fn: Callable[[int], None]) -> None:
        self._wait(next(self._ids), at_ns, fn)

    def call_later(self, delay_s: float, fn: Callable[[int], None]) -> None:
        self.call_at(self.now_ns + int(delay_s * 1e9), fn)

    def every(self, interval_s: float, fn: Callable[[int], None]) -> None:
        """Call ``fn(now_ns)`` every ``interval_s``, starting one interval from now."""
        step = int(interval_s * 1e9)
        if step <= 0:
            raise ValueError("interval must be positive")

        def schedule(at_ns: int) -> None:
            def tick(now_ns: int) -> None:
                missed = max(now_ns - at_ns, 0) // step
                schedule(at_ns + (missed + 1) * step)  # first, so an error in fn cannot end the series
                fn(now_ns)

            self.call_at(at_ns, tick)

        schedule(self.now_ns + step)

    def close(self) -> None:
        """Cancel every timer; later requests are ignored."""
        self._closed = True
        for handle in self._handles.values():
            handle.cancel()
        self._handles.clear()

    def _wait(self, key: int, at_ns: int, fn: Callable[[int], None]) -> None:
        if self._closed:
            return
        delay_s = min(max((at_ns - time.time_ns()) / 1e9, 0.0), self._MAX_WAIT_S)
        self._handles[key] = self._loop.call_later(delay_s, self._fire, key, at_ns, fn)

    def _fire(self, key: int, at_ns: int, fn: Callable[[int], None]) -> None:
        self._handles.pop(key, None)
        now = time.time_ns()
        if now < at_ns:
            self._wait(key, at_ns, fn)
            return
        try:
            fn(now)
        except Exception:  # noqa: BLE001 - one bad callback must not stop the session
            self.errors += 1
            log.exception("timer callback %r failed", fn)
