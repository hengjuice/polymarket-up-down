from datetime import datetime, timezone

import numpy as np
import pytest

from crypto_binaries.core.events import PriceTick
from crypto_binaries.research.grade import TAUS, _load_trades, _market_price, _probability, grade, report
from crypto_binaries.venues.polymarket.history_markets import import_markets
from crypto_binaries.venues.polymarket.history_trades import import_trades
from crypto_binaries.instruments.updown import SeriesSpec
from crypto_binaries.models.pricing import digital_up_prob
from crypto_binaries.storage.reader import read_table
from crypto_binaries.storage.writer import write_events
from test_history import FakeGamma

UTC = timezone.utc
S = 1_000_000_000
JAN1 = datetime(2026, 1, 1, tzinfo=UTC)
JAN2 = datetime(2026, 1, 2, tzinfo=UTC)


def _history(tmp_path):
    import_markets(tmp_path, [SeriesSpec.parse("btc-5m")], JAN1, JAN2, fetch=FakeGamma())
    return {m["condition_id"]: m for m in read_table(tmp_path, "markets").table.to_pylist()}


def _fake_trades(markets):
    def fetch(cid):
        m = markets[cid]
        start = m["start_ns"] // S
        return [
            {"timestamp": start + 20, "token_id": m["up_token"], "price": 0.6, "size": 10, "side": "BUY",
             "transaction_hash": "a"},
            {"timestamp": start + 200, "token_id": m["down_token"], "price": 0.3, "size": 5, "side": "SELL",
             "transaction_hash": "b"},
        ]
    return fetch


def test_import_trades_samples_markets_and_reuses_finished_months(tmp_path):
    markets = _history(tmp_path)
    fetch = _fake_trades(markets)
    s = import_trades(tmp_path, "btc-5m", JAN1, JAN2, every=2, fetch=fetch, workers=2)
    assert (s.markets, s.trades) == (144, 288)
    rows = read_table(tmp_path, "trades").table.to_pylist()
    assert rows[0]["venue"] == "polymarket" and rows[0]["ts_exch_ns"] % S == 0
    assert [r["ts_exch_ns"] for r in rows] == sorted(r["ts_exch_ns"] for r in rows)

    calls = []
    s = import_trades(tmp_path, "btc-5m", JAN1, datetime(2026, 2, 5, tzinfo=UTC), every=2,
                      fetch=lambda cid: calls.append(cid) or [], workers=2)
    assert s.months_cached == 1 and calls == []  # January finished and on disk


def test_trades_become_up_prices_and_stale_trades_are_ignored(tmp_path):
    markets = _history(tmp_path)
    import_trades(tmp_path, "btc-5m", JAN1, JAN2, fetch=_fake_trades(markets), workers=2)
    trades = _load_trades(tmp_path, "btc-5m")
    cid, m = next(iter(markets.items()))
    start = m["start_ns"] // S
    ts, up = trades[cid]
    assert list(ts) == [start + 20, start + 200] and list(up) == [0.6, pytest.approx(0.7)]  # DOWN 0.3 -> UP 0.7
    t = np.array([start + 20, start + 21, start + 60, start + 201, start + 290])
    got = _market_price(trades[cid], t)
    assert np.isnan(got[0])  # no trade strictly before
    assert got[1] == 0.6 and np.isnan(got[2])  # 40 s old: stale
    assert got[3] == pytest.approx(0.7) and np.isnan(got[4])


def test_vectorized_probability_matches_the_live_formula():
    spot = np.array([100.2, 99.9, 100.05])
    tau = np.array([200.0, 90.0, 30.0])
    sigma = np.full(3, 3e-4)
    realized = np.array([0.0, 0.0, 100.3])
    point = _probability(spot, 100.0, sigma, tau, False, realized)
    twap = _probability(spot, 100.0, sigma, tau, True, realized)
    for i in range(3):
        assert point[i] == pytest.approx(digital_up_prob(spot[i], 100.0, 3e-4, tau[i]))
        kw = {"twap_s": 60, "realized_avg": realized[i]} if tau[i] < 60 else {"twap_s": 60}
        assert twap[i] == pytest.approx(digital_up_prob(spot[i], 100.0, 3e-4, tau[i], **kw))


def test_grade_end_to_end(tmp_path):
    markets = _history(tmp_path)
    import_trades(tmp_path, "btc-5m", JAN1, JAN2, fetch=_fake_trades(markets), workers=2)
    rng = np.random.default_rng(1)
    first = int(JAN1.timestamp()) - 3600
    secs = np.arange(first, int(JAN2.timestamp()) + 600)
    prices = 60_000 * np.exp(np.cumsum(rng.normal(0, 2e-4, secs.size)))
    ticks = [PriceTick(venue="binance", kind="spot", asset="BTC", ts_exch_ns=int(t) * S, ts_recv_ns=int(t) * S,
                       price=float(p)) for t, p in zip(secs, prices)]
    write_events(tmp_path / "prices" / "prices-202601-binance-BTC.parquet", PriceTick, ticks)

    g = grade(tmp_path, "btc-5m", "BTC")
    assert g.markets_considered == 288 and g.markets_graded == 288
    assert g.p_model.size == 288 * TAUS.size
    assert np.all((g.p_model >= 0) & (g.p_model <= 1))
    quoted = ~np.isnan(g.p_market)
    # Trades at +20 s and +200 s; each is the market price for the next 3 grid moments (10, 20, 30 s later).
    assert quoted.sum() == 288 * 6
    late = grade(tmp_path, "btc-5m", "BTC", price="late")
    latest = grade(tmp_path, "btc-5m", "BTC", price="latest")
    # The outcomes here are random, so only check that each option prices a different moment.
    assert not np.allclose(late.p_model, g.p_model) and not np.allclose(latest.p_model, g.p_model)
    assert "latest price (like v4)" in report(latest)
    text = report(g)
    assert "Graded 288 of 288" in text and "By time left" in text and "Reliability" in text
