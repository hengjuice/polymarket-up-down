import math

import pytest

from crypto_binaries.marketdata.book import BookStore
from crypto_binaries.core.bus import Bus
from crypto_binaries.core.events import BookEvent, MarketMeta, PriceTick
from crypto_binaries.models.fairvalue import MODELS, FairValuePredictor, ModelSpec
from crypto_binaries.models.pricing import digital_up_prob

V1_ONLY = (MODELS[0],)

S = 1_000_000_000
START = 1_795_833_300 * S
END = START + 300 * S


def _meta(slug="btc-updown-5m-1795833300", start=START, end=END, rule="point"):
    return MarketMeta(
        slug=slug, series="btc-5m", asset="BTC", duration_s=300, condition_id="0xc",
        up_token="UP", down_token="DOWN", start_ns=start, end_ns=end, tick_size=0.01, min_size=5,
        fee_rate=0.05, fee_exponent=1, fee_taker_only=True, fee_rebate_rate=0.2,
        twap_enabled=True, twap_lookback_s=60, resolution_source="chainlink", settle_rule=rule,
        ts_recv_ns=0,
    )


def _tick(ts_ns, price, venue="chainlink"):
    return PriceTick(venue=venue, kind="oracle", asset="BTC", ts_exch_ns=ts_ns, ts_recv_ns=ts_ns, price=price)


def _setup(min_vol_samples=10, models=V1_ONLY):
    bus = Bus()
    books = BookStore()
    bus.subscribe(books, BookEvent)
    predictor = FairValuePredictor(bus, books, min_vol_samples=min_vol_samples, models=models)
    return bus, books, predictor


def _feed_path(bus, start_s, end_s, base=60_000.0):
    """1 Hz oracle ticks with a small zig-zag so volatility is non-zero."""
    for i, t in enumerate(range(start_s, end_s)):
        bus.publish(_tick(t * S, base * (1.0005 if i % 2 else 0.9995)))


def test_strike_is_first_tick_at_or_after_start_and_prediction_matches_formula():
    bus, _, predictor = _setup()
    bus.publish(_meta())
    _feed_path(bus, START // S - 30, START // S)  # 30 s of pre-start history
    bus.publish(_tick(START, 60_010.0))  # strike tick
    bus.publish(_tick(START + 100 * S, 60_100.0))
    bus.publish(BookEvent(market="m", asset_id="UP", ts_exch_ns=1, ts_recv_ns=1, action="level",
                          side="bid", price=0.70, size=10))
    bus.publish(BookEvent(market="m", asset_id="UP", ts_exch_ns=1, ts_recv_ns=1, action="level",
                          side="ask", price=0.72, size=10))

    now = START + 120 * S
    (p,) = predictor.predict(now)
    assert (p.strike, p.strike_ts_ns, p.spot) == (60_010.0, START, 60_100.0)
    assert p.tau_s == pytest.approx(180.0)
    assert p.p_point == pytest.approx(digital_up_prob(60_100.0, 60_010.0, p.sigma, 180.0))
    assert p.p_twap == pytest.approx(digital_up_prob(60_100.0, 60_010.0, p.sigma, 180.0, twap_s=60))
    assert math.isnan(p.realized_avg)  # TWAP window not reached yet
    assert (p.up_bid, p.up_ask, p.up_mid) == (0.70, 0.72, pytest.approx(0.71))


def test_inside_twap_window_uses_realized_average():
    bus, _, predictor = _setup()
    bus.publish(_meta())
    _feed_path(bus, START // S - 30, START // S)
    bus.publish(_tick(START, 60_000.0))
    for t in range(END // S - 60, END // S - 30):  # first half of the TWAP window at 60,200
        bus.publish(_tick(t * S, 60_200.0))
    (p,) = predictor.predict(END - 30 * S)
    assert p.realized_avg == pytest.approx(60_200.0)
    assert p.p_twap > p.p_point - 1e-12  # locked-in average above strike


def test_no_strike_when_recorder_joins_mid_window():
    bus, _, predictor = _setup()
    bus.publish(_meta())
    _feed_path(bus, START // S + 10, START // S + 60)  # first tick seen is after the start
    assert predictor.predict(START + 90 * S) == []
    assert math.isnan(predictor.markets["btc-updown-5m-1795833300"].strike)


def test_waits_for_volatility_warmup_and_ignores_other_venues():
    bus, _, predictor = _setup(min_vol_samples=1000)
    bus.publish(_meta())
    _feed_path(bus, START // S - 30, START // S + 1)
    assert predictor.predict(START + 60 * S) == []

    bus2, _, predictor2 = _setup()
    bus2.publish(_meta())
    for t in range(START // S - 30, START // S + 30):
        bus2.publish(_tick(t * S, 60_000.0, venue="binance"))
    assert predictor2.predict(START + 60 * S) == []


def test_every_model_priced_at_the_same_instant_with_its_own_vol():
    bus, _, predictor = _setup(models=MODELS)
    bus.publish(_meta())
    _feed_path(bus, START // S - 120, START // S)  # enough history for 30 s returns
    bus.publish(_tick(START, 60_000.0))
    _feed_path(bus, START // S + 1, START // S + 60)

    preds = predictor.predict(START + 90 * S)
    assert sorted(p.model for p in preds) == ["lognormal-v1", "lognormal-v2", "lognormal-v3"]  # v4 needs exchange prices
    v1, v2, v3 = sorted(preds, key=lambda p: p.model)
    assert v1.ts_recv_ns == v2.ts_recv_ns and v1.strike == v2.strike and v1.spot == v2.spot
    # The zig-zag path mean-reverts every second: big 1 s returns, tiny 30 s returns.
    assert v2.sigma < v1.sigma
    # On a point-rule market v3 keeps the point strike, so it matches v2 exactly.
    assert (v3.strike, v3.p_point, v3.p_twap) == (v2.strike, v2.p_point, v2.p_twap)


def test_v3_uses_the_60s_average_before_the_start_on_twap_markets():
    v3 = next(m for m in MODELS if m.id == "lognormal-v3")
    bus, _, predictor = _setup(models=(MODELS[1], v3))
    bus.publish(_meta(rule="twap"))
    for t in range(START // S - 120, START // S - 60):
        bus.publish(_tick(t * S, 59_000.0 + (t % 2)))  # older history: not in the average
    for t in range(START // S - 60, START // S):
        bus.publish(_tick(t * S, 60_000.0 + (t % 2) * 20))  # alternates 60,000 / 60,020
    bus.publish(_tick(START, 60_100.0))  # tick at the start is included
    for t in range(START // S + 1, START // S + 90):
        bus.publish(_tick(t * S, 60_050.0 + (t % 2)))

    preds = {p.model: p for p in predictor.predict(START + 100 * S)}
    window = [60_000.0 + (t % 2) * 20 for t in range(START // S - 60, START // S)] + [60_100.0]
    assert preds["lognormal-v3"].strike == pytest.approx(sum(window) / len(window))
    assert preds["lognormal-v3"].strike_ts_ns == START
    assert preds["lognormal-v2"].strike == 60_100.0  # point strike: the first tick at the start


def test_v3_skips_a_market_without_a_full_minute_before_the_start():
    v3 = next(m for m in MODELS if m.id == "lognormal-v3")
    bus, _, predictor = _setup(models=(MODELS[0], v3))
    bus.publish(_meta(rule="twap"))
    for t in range(START // S - 20, START // S + 80):  # only 20 s of history before the start
        bus.publish(_tick(t * S, 60_000.0 + (t % 2)))
    assert [p.model for p in predictor.predict(START + 85 * S)] == ["lognormal-v1"]


def test_model_waits_for_its_own_warmup():
    slow = ModelSpec("slow", vol_halflife_s=600.0, vol_horizon_s=300.0)
    bus, _, predictor = _setup(models=(MODELS[0], slow))
    bus.publish(_meta())
    _feed_path(bus, START // S - 60, START // S)
    bus.publish(_tick(START, 60_000.0))
    _feed_path(bus, START // S + 1, START // S + 30)
    assert [p.model for p in predictor.predict(START + 40 * S)] == ["lognormal-v1"]


def test_no_predictions_before_start_or_after_end():
    bus, _, predictor = _setup()
    bus.publish(_meta())
    _feed_path(bus, START // S - 30, START // S + 1)
    assert predictor.predict(START - S) == []
    assert predictor.predict(END) == []
