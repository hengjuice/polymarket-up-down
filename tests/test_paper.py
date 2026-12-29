"""Paper trading on a real event loop and clock, with hand-fed market data instead of the network."""

import asyncio
import time

import pytest

from crypto_binaries.cli import main
from crypto_binaries.core.events import FeedStatus
from crypto_binaries.engine.live import LiveConfig, LiveSession
from crypto_binaries.engine.paper import PaperConfig, PaperTrader, report_folder, run_paper
from crypto_binaries.strategies.base import Strategy
from factories import S, book, clear, meta, resolution


class BuyOnce(Strategy):
    """Buys 10 UP at the ask as soon as there is one."""

    name = "buy-once"

    def __init__(self, size=10.0):
        self.size, self.order = size, None

    def start(self, ctx):
        self.ctx = ctx
        ctx.every(0.02, self.on_timer)

    def on_timer(self, now_ns):
        ask = self.ctx.best_ask("UP")
        if self.order is None and ask == ask:
            self.order = self.ctx.buy("UP", ask, self.size, tag="test")


def _session(tmp_path, strategy, **kw):
    live = LiveConfig(series=(), feeds=(), out=tmp_path, predict_every_s=0)
    session = LiveSession(live)
    return session, PaperTrader(session, strategy, PaperConfig(live=live, latency_ms=30, **kw))


def _market():
    now = time.time_ns()
    return meta(start_ns=now - 60 * S, end_ns=now + 240 * S, ts=now)


async def _trade(tmp_path, strategy, *, settle=True, **kw):
    session, trader = _session(tmp_path, strategy, **kw)
    now = time.time_ns()
    m = _market()
    session.bus.publish(m)
    session.bus.publish(clear("UP", now))
    session.bus.publish(book("UP", "ask", 0.40, 100, now, action="level"))
    session.bus.publish(book("UP", "bid", 0.38, 100, now, action="level"))
    await asyncio.sleep(0.2)
    if settle:
        session.bus.publish(resolution(m.slug, up_won=True, ts=time.time_ns()))
    trader.close()
    session.sink.flush()
    session.sink.close()
    return session, trader


def test_a_live_order_fills_after_the_delay_and_is_saved(tmp_path):
    _, trader = asyncio.run(_trade(tmp_path, BuyOnce()))
    (fill,) = trader.desk.exchange.fills
    order = trader.strategy.order
    assert (fill.price, fill.size, order.status) == (0.40, 10, "filled")
    assert fill.ts_ns - order.created_ns >= 30_000_000
    fee = 10 * 0.05 * 0.40 * 0.60
    assert trader.desk.portfolio.cash == pytest.approx(1000 - 4 - fee + 10)
    assert trader.flat()

    text = report_folder(tmp_path)  # rebuilt from disk
    assert "strategy buy-once" in text and "1 markets settled, 1 won" in text
    assert f"P&L ${6 - fee:+,.2f}" in text and f"P&L ${6 - fee:+,.2f}" in trader.report()


def test_an_interrupted_session_can_be_settled_later(tmp_path, capsys):
    asyncio.run(_trade(tmp_path, BuyOnce(), settle=False))
    assert "0 markets settled" in report_folder(tmp_path) and "1 still open" in report_folder(tmp_path)

    asked = []

    def fetch(metas):
        asked.extend(m.slug for m in metas)
        return [resolution(m.slug, up_won=False, ts=1) for m in metas]

    assert "1 markets settled, 0 won: P&L $-4.12" in report_folder(tmp_path, fetch)
    assert asked == ["btc-updown-5m-1000"]
    main(["paper-report", str(tmp_path), "--offline"])
    assert "1 still open" in capsys.readouterr().out


def test_no_orders_beyond_the_cash_in_the_account(tmp_path):
    strategy = BuyOnce(size=50)
    _, trader = asyncio.run(_trade(tmp_path, strategy, start_cash=10.0))  # 50 x $0.40 = $20
    assert strategy.order is None and trader.desk.exchange.fills == []
    assert trader.desk.ctx.refused["buy: not enough cash"] > 1


def test_a_dropped_book_feed_stops_trading_but_keeps_the_position_valued(tmp_path):
    async def go():
        strategy = BuyOnce()
        session, trader = _session(tmp_path, strategy)
        m = _market()

        class Feed:
            pass

        feed = Feed()
        feed.meta = m
        session._market_feeds[m.slug] = (feed, None, None)
        now = time.time_ns()
        session.bus.publish(m)
        session.bus.publish(book("UP", "ask", 0.40, 100, now))
        session.bus.publish(book("UP", "bid", 0.38, 100, now))
        await asyncio.sleep(0.15)
        before = trader.desk.value()
        session.bus.publish(FeedStatus(venue="polymarket", name=f"polymarket:{m.slug}", status="disconnected",
                                       detail="", ts_recv_ns=time.time_ns()))
        ask = trader.desk.ctx.best_ask("UP")
        after = trader.desk.value()
        order = trader.desk.ctx.buy("UP", 0.40, 5)
        await asyncio.sleep(0.1)
        trader.close()
        return before, after, ask, order

    before, after, ask, order = asyncio.run(go())
    assert after == pytest.approx(before)  # still marked at the last bid
    assert ask != ask  # NaN: nothing to trade against
    assert order.status == "cancelled" and order.filled == 0


def test_a_halted_desk_takes_no_new_orders_and_close_cancels_the_rest(tmp_path):
    async def go():
        session, trader = _session(tmp_path, BuyOnce(size=0))
        now = time.time_ns()
        session.bus.publish(_market())
        session.bus.publish(book("DOWN", "ask", 0.60, 100, now))
        resting = trader.desk.ctx.buy("DOWN", 0.50, 5, kind="maker")
        await asyncio.sleep(0.1)
        assert resting.status == "resting" and not trader.flat()
        trader.desk.exchange.halt("session is ending")
        refused = trader.desk.ctx.buy("DOWN", 0.60, 5)
        trader.close()
        return resting, refused, trader

    resting, refused, trader = asyncio.run(go())
    assert (resting.status, resting.reason) == ("cancelled", "session ended")
    assert refused.status == "rejected" and refused.id not in trader.desk.exchange.orders
    assert trader.flat()


def test_an_interrupted_run_still_shows_its_report(tmp_path):
    live = LiveConfig(series=(), feeds=(), out=tmp_path, predict_every_s=0)
    shown = []

    async def go():
        task = asyncio.create_task(run_paper(BuyOnce(), PaperConfig(live=live), show=shown.append))
        await asyncio.sleep(0.3)
        task.cancel()  # what Ctrl-C does
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(go())
    assert len(shown) == 1 and "simulated, no real orders" in shown[0]


def test_a_timed_run_waits_for_held_markets_to_settle(tmp_path):
    async def go(settle):
        session = LiveSession(LiveConfig(series=(), feeds=(), out=tmp_path, predict_every_s=0, duration_s=0.5))
        held = [True]
        if settle:
            asyncio.get_running_loop().call_later(2.0, held.clear)
        started = time.monotonic()
        await session.run(finished=lambda: not held, finish_wait_s=3.5)
        assert session.registry.paused
        return time.monotonic() - started

    async def both():
        return await asyncio.gather(go(True), go(False))

    settled, gave_up = asyncio.run(both())
    assert 1.5 < settled < 3.9 < gave_up < 7
