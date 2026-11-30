import pytest

from crypto_binaries.markets import SeriesSpec
from crypto_binaries.markets.gamma import event_slug, parse_market_meta, parse_resolution, window_start

UP = "111"
DOWN = "222"


def _event(**market_overrides):
    market = {
        "conditionId": "0xabc",
        "clobTokenIds": f'["{UP}", "{DOWN}"]',
        "outcomes": '["Up", "Down"]',
        "outcomePrices": '["0.5", "0.5"]',
        "eventStartTime": "2026-11-28T02:35:00Z",
        "endDate": "2026-11-28T02:40:00Z",
        "orderPriceMinTickSize": 0.01,
        "orderMinSize": 5,
        "feeSchedule": {"exponent": 1, "rate": 0.05, "takerOnly": True, "rebateRate": 0.2},
        "cryptoMarketConfig": {"id": "btc-5m-twap-60", "twapEnabled": True, "twapLookbackSeconds": 60},
        "resolutionSource": "https://data.chain.link/streams/btc-usd",
        "closed": False,
    }
    market.update(market_overrides)
    return {"slug": "btc-updown-5m-1795833300", "markets": [market]}


def test_window_and_slug():
    assert window_start(1795833461.9, 300) == 1795833300
    assert event_slug("BTC", "5m", 1795833300) == "btc-updown-5m-1795833300"


def test_series_spec_parse():
    spec = SeriesSpec.parse("ETH-15m")
    assert (spec.asset, spec.duration, spec.key, spec.duration_s) == ("eth", "15m", "eth-15m", 900)
    with pytest.raises(ValueError):
        SeriesSpec.parse("btc-1h")


def test_parse_market_meta():
    meta = parse_market_meta(_event(), series="btc-5m", asset="btc", duration_s=300, ts_recv_ns=1)
    assert meta is not None
    assert (meta.up_token, meta.down_token, meta.asset) == (UP, DOWN, "BTC")
    assert meta.end_ns - meta.start_ns == 300 * 1_000_000_000
    assert (meta.fee_rate, meta.fee_exponent, meta.fee_taker_only, meta.fee_rebate_rate) == (0.05, 1.0, True, 0.2)
    assert (meta.twap_enabled, meta.twap_lookback_s) == (True, 60)


def test_parse_market_meta_respects_outcome_order():
    meta = parse_market_meta(_event(outcomes='["Down", "Up"]'), series="btc-5m", asset="btc",
                             duration_s=300, ts_recv_ns=1)
    assert (meta.up_token, meta.down_token) == (DOWN, UP)


def test_parse_resolution_only_when_final():
    assert parse_resolution(_event(), end_ns=0, ts_recv_ns=1) is None
    assert parse_resolution(_event(closed=True), end_ns=0, ts_recv_ns=1) is None  # still 0.5/0.5
    res = parse_resolution(_event(closed=True, outcomePrices='["0", "1"]'), end_ns=5, ts_recv_ns=1)
    assert (res.up_price, res.down_price, res.end_ns) == (0.0, 1.0, 5)
