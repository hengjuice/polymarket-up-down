"""Clocks: the one place time comes from.

Strategies, the predictor and the simulated exchange never sleep or read the
wall clock. They ask a ``Clock`` for the current time and to call them back
later. ``SimLoop`` implements it on a simulated clock for replays and
backtests; a live clock for paper trading only has to implement the same four
members.
"""

from __future__ import annotations

import heapq
import itertools
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from typing import Any, Protocol

from crypto_binaries.core.bus import Bus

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
