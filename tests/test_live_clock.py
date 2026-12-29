import asyncio
import time

import pytest

from crypto_binaries.core import clock as clock_module
from crypto_binaries.core.clock import LiveClock

MS = 1_000_000


def test_timers_fire_in_order_with_the_actual_time_and_never_early():
    async def go():
        clock, got = LiveClock(), []
        t0 = clock.now_ns
        clock.call_at(t0 + 60 * MS, lambda now: got.append(("b", now)))
        clock.call_later(0.02, lambda now: got.append(("a", now)))
        clock.call_at(t0 - 1, lambda now: got.append(("past", now)))
        await asyncio.sleep(0.15)
        return t0, got

    t0, got = asyncio.run(go())
    assert [name for name, _ in got] == ["past", "a", "b"]
    assert got[1][1] >= t0 + 20 * MS and got[2][1] >= t0 + 60 * MS


def test_every_survives_errors_and_stops_on_close():
    async def go():
        clock, calls = LiveClock(), []

        def fn(now):
            calls.append(now)
            raise RuntimeError("boom")

        clock.every(0.03, fn)
        await asyncio.sleep(0.2)
        clock.close()
        n = len(calls)
        clock.call_later(0.0, fn)  # ignored after close
        await asyncio.sleep(0.08)
        return n, len(calls), clock.errors

    before, after, errors = asyncio.run(go())
    assert before >= 3 and after == before == errors


def test_every_skips_missed_runs_instead_of_bursting():
    async def go():
        clock, calls = LiveClock(), []
        clock.every(0.03, calls.append)
        await asyncio.sleep(0)
        time.sleep(0.3)  # the process was held up for ten intervals
        await asyncio.sleep(0.01)
        burst = len(calls)
        clock.close()
        return burst

    assert asyncio.run(go()) == 1


def test_long_waits_follow_the_wall_clock(monkeypatch):
    """A wall-clock jump (sleep, NTP correction) moves the timer with it."""
    monkeypatch.setattr(LiveClock, "_MAX_WAIT_S", 0.02)
    real, jump = time.time_ns, [0]

    class FakeTime:
        time_ns = staticmethod(lambda: real() + jump[0])

    monkeypatch.setattr(clock_module, "time", FakeTime)

    async def go():
        clock, got = LiveClock(), []
        clock.call_later(3600.0, got.append)
        await asyncio.sleep(0.05)
        assert got == []
        jump[0] = 3600 * 1000 * MS
        await asyncio.sleep(0.08)
        return got

    assert len(asyncio.run(go())) == 1


def test_interval_must_be_positive():
    async def go():
        with pytest.raises(ValueError):
            LiveClock().every(0, lambda now: None)

    asyncio.run(go())
