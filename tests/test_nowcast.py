import math

import pytest

from crypto_binaries.core.bus import Bus
from crypto_binaries.core.events import PriceTick
from crypto_binaries.marketdata.book import BookStore
from crypto_binaries.models.fairvalue import MODELS, FairValuePredictor
from crypto_binaries.models.nowcast import MAX_ORACLE_AGE_S, MAX_QUOTE_AGE_S, OracleNowcast
from factories import S, meta, tick

LAG = 2 * S  # Chainlink ticks arrive about 2 s after their timestamp


def _warm(n: OracleNowcast, venues: dict, seconds: int = 60, start: int = 1000) -> int:
    """Feed ``venues`` (name -> price at second t) and Chainlink = 100 for a while; returns the last second."""
    for t in range(start, start + seconds):
        for name, price in venues.items():
            n.on_quote(name, price(t), t * S, t * S)
        n.on_oracle(100.0, (t - 2) * S, t * S)
    return start + seconds - 1


def test_removes_the_venue_offset_and_moves_before_chainlink_does():
    n = OracleNowcast()
    t = _warm(n, {"binance": lambda t: 100.1})  # USDT venue sits 10 bp higher
    assert n.price(t * S) == pytest.approx(100.0)
    n.on_quote("binance", 100.1 * 1.001, (t + 1) * S, (t + 1) * S)  # +10 bp, Chainlink has not ticked yet
    assert n.price((t + 1) * S) == pytest.approx(100.1)


def test_offset_is_measured_against_the_quote_from_the_ticks_own_time():
    n = OracleNowcast(min_samples=1)
    for t in range(1000, 1010):
        n.on_quote("binance", 100.0 if t < 1006 else 200.0, t * S, t * S)
    n.on_oracle(100.0, 1006 * S, 1009 * S)  # stamped 1006: compared with the quote at 1005, not the latest
    assert n.venues["binance"].offset == pytest.approx(0.0)


def test_a_venue_that_tracks_badly_counts_for_little():
    n = OracleNowcast()
    t = _warm(n, {"good": lambda t: 100.0, "noisy": lambda t: 100.0 + (0.2 if t % 2 else -0.2)})
    n.on_quote("good", 100.0, (t + 1) * S, (t + 1) * S)
    n.on_quote("noisy", 110.0, (t + 1) * S, (t + 1) * S)
    assert n.price((t + 1) * S) == pytest.approx(100.0, abs=0.01)


def test_no_estimate_when_warming_up_or_when_a_source_is_silent():
    n = OracleNowcast()
    assert math.isnan(n.price(1000 * S))
    t = _warm(n, {"binance": lambda t: 100.0}, seconds=20)
    assert math.isnan(n.price(t * S))  # not enough comparisons yet
    t = _warm(n, {"binance": lambda t: 100.0}, start=t + 1)
    assert n.price(t * S) == pytest.approx(100.0)
    assert math.isnan(n.price(t * S + int((MAX_QUOTE_AGE_S + 1) * S)))  # exchange silent

    late = t * S + int((MAX_ORACLE_AGE_S + 1) * S)
    n.on_quote("binance", 100.0, late, late)
    assert math.isnan(n.price(late))  # Chainlink silent


def _predictor():
    bus = Bus()
    models = tuple(m for m in MODELS if m.id in ("lognormal-v3", "lognormal-v4"))
    return bus, FairValuePredictor(bus, BookStore(), models=models, min_vol_samples=10)


def _oracle(t, price):
    return PriceTick(venue="chainlink", kind="oracle", asset="BTC", ts_exch_ns=t * S, ts_recv_ns=t * S + LAG,
                     price=price)


def _run(bus, until, exchange=True):
    """Window starts at 1000 s. Chainlink wobbles around 60,000 until ``until``."""
    for t in range(880, until):
        if exchange:
            bus.publish(tick("BTC", 60_050.0 + 5 * math.sin(t / 7), t * S, venue="coinbase"))
        bus.publish(_oracle(t - 2, 60_000.0 + 5 * math.sin((t - 3) / 7)))


def test_v4_prices_an_exchange_move_that_chainlink_has_not_reported():
    bus, predictor = _predictor()
    bus.publish(meta(rule="twap"))
    _run(bus, 1100)
    before = {p.model: p for p in predictor.predict(1100 * S)}
    bus.publish(tick("BTC", 60_050.0 * 1.001, 1100 * S, venue="coinbase"))
    after = {p.model: p for p in predictor.predict(1100 * S)}

    assert after["lognormal-v3"].p_twap == before["lognormal-v3"].p_twap
    assert after["lognormal-v4"].p_twap > before["lognormal-v4"].p_twap + 0.2
    assert after["lognormal-v4"].spot == pytest.approx(60_060.0, abs=5)
    assert after["lognormal-v4"].strike == after["lognormal-v3"].strike
    assert after["lognormal-v4"].sigma == after["lognormal-v3"].sigma


def test_v4_fills_the_seconds_the_last_tick_does_not_cover_in_the_final_minute():
    bus, predictor = _predictor()
    bus.publish(meta(rule="twap"))  # ends at 1300, so the average starts at 1240
    _run(bus, 1250)
    bus.publish(tick("BTC", 60_050.0 * 1.01, 1250 * S, venue="coinbase"))
    preds = {p.model: p for p in predictor.predict(1250 * S)}
    v3, v4 = preds["lognormal-v3"], preds["lognormal-v4"]
    # Last tick is stamped 1247: 3 of the 10 elapsed seconds are missing, filled halfway to the +1% estimate.
    assert v4.realized_avg - v3.realized_avg == pytest.approx(0.3 * 0.5 * 600, rel=0.05)


def test_v4_stays_silent_without_exchange_prices():
    bus, predictor = _predictor()
    bus.publish(meta(rule="twap"))
    _run(bus, 1100, exchange=False)
    assert [p.model for p in predictor.predict(1100 * S)] == ["lognormal-v3"]
