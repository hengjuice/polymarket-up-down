import io
import math
import zipfile
from datetime import datetime, timezone

import numpy as np
import pyarrow.parquet as pq
import pytest

from crypto_binaries.venues.binance.history import daily_url, import_binance, klines_to_prices, monthly_url
from crypto_binaries.research.proxy import Markets, evaluate, format_scores

UTC = timezone.utc
S = 1_000_000_000


def _zip(rows, header=False):
    lines = (["open_time,open,high,low,close,volume,close_time,quote_volume,count,"
              "taker_buy_volume,taker_buy_quote_volume,ignore"] if header else [])
    lines += [f"{t},1,1,1,{p},0.1,{t + 999},1,1,0.1,1,0" for t, p in rows]
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("BTCUSDT-1s.csv", "\n".join(lines) + "\n")
    return buf.getvalue()


def test_klines_in_microseconds_milliseconds_and_with_header():
    us = [(1795824001_000000, 60001.5), (1795824000_000000, 60000.0)]  # out of order on purpose
    t = klines_to_prices(_zip(us), "BTC").to_pylist()
    assert [r["ts_exch_ns"] for r in t] == [1795824001 * S, 1795824002 * S]  # end of each second, sorted
    assert [r["price"] for r in t] == [60000.0, 60001.5]
    assert (t[0]["venue"], t[0]["kind"], t[0]["asset"]) == ("binance", "spot", "BTC") and math.isnan(t[0]["bid"])

    ms = klines_to_prices(_zip([(1735689600_000, 1.0)], header=True), "ETH").to_pylist()
    assert ms[0]["ts_exch_ns"] == 1735689601 * S and ms[0]["asset"] == "ETH"


def test_import_uses_monthly_files_then_daily_for_the_current_month(tmp_path):
    jan = datetime(2026, 1, 1, tzinfo=UTC)
    requested = []

    def download(url):
        requested.append(url)
        if url == monthly_url("BTCUSDT", jan):
            return _zip([(1767225600_000000 + i * 1_000_000, 100.0 + i) for i in range(3)])
        if url == daily_url("BTCUSDT", datetime(2026, 2, 1).date()):
            return _zip([(1769904000_000000, 200.0)])
        return None  # Feb 2 not published yet

    s = import_binance(tmp_path, "BTCUSDT", jan, datetime(2026, 2, 3, tzinfo=UTC), download=download)
    assert (s.months_fetched, s.seconds, s.missing_days) == (2, 4, ["2026-02-02"])
    assert pq.read_table(tmp_path / "prices" / "prices-202601-binance-BTC.parquet").num_rows == 3

    requested.clear()
    s = import_binance(tmp_path, "BTCUSDT", jan, datetime(2026, 2, 3, tzinfo=UTC), download=download)
    assert s.months_cached == 1 and all("2026-01" not in u for u in requested)  # January reused


def test_proxy_search_finds_the_delay_and_the_usdt_offset():
    rng = np.random.default_rng(3)
    n = 20_000
    chainlink = 60_000 * np.exp(np.cumsum(rng.normal(0, 3e-4, n)))
    binance = np.empty(n)
    binance[:-1] = chainlink[1:] * 1.0005  # Binance runs 1 s ahead and 5 bp rich (USDT)
    binance[-1] = binance[-2]
    t0 = 1_000_000

    starts = np.arange(t0 + 300, t0 + n - 700, 300)
    ends = starts + 300
    twap = np.arange(starts.size) % 2 == 0

    def official(t, is_twap):
        i = t - t0
        return chainlink[i - 60:i + 1].mean() if is_twap else chainlink[i]

    strike = np.array([official(s, w) for s, w in zip(starts, twap)])
    final = np.array([official(e, w) for e, w in zip(ends, twap)])
    markets = Markets(starts, ends, twap, strike, final, final >= strike)

    scores = evaluate(markets, t0, binance)
    for rule in ("point", "twap"):
        best = min((s for s in scores if s.rule == rule), key=lambda s: s.move_bp_abs_median)
        assert (best.k, best.lag) == (1, -1)
        # The 5 bp offset also scales every move by 1.0005, so a tiny move error remains.
        assert best.move_bp_abs_median < 0.05
        assert best.agree == 1.0 and best.level_bp_median == pytest.approx(5.0, abs=0.01)
    text = format_scores(scores)
    assert "TWAP-rule markets" in text and "plain Binance close" in text
