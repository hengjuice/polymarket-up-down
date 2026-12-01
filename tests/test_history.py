import json
import math
from datetime import datetime, timedelta, timezone

from crypto_binaries.core.events import MarketMeta, Resolution
from crypto_binaries.core.timeutil import month_starts
from crypto_binaries.engine.replay import load_stream
from crypto_binaries.instruments.updown import SeriesSpec
from crypto_binaries.storage.reader import read_table
from crypto_binaries.venues.polymarket.history_markets import block_hours, blocks, format_summary, import_markets

UTC = timezone.utc
BTC5 = SeriesSpec.parse("btc-5m")


def _iso(ts):
    return datetime.fromtimestamp(ts, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _event(asset, start, duration=300, official=True, up_won=None):
    up_won = (start // duration) % 2 == 0 if up_won is None else up_won
    strike = 60_000.0 + start % 97
    final = strike + (5.0 if up_won else -5.0)
    return {
        "slug": f"{asset}-updown-5m-{start}",
        "startTime": _iso(start),
        "eventMetadata": {"priceToBeat": strike, "finalPrice": final} if official else None,
        "description": "...the time-weighted average price (TWAP)...",
        "markets": [{
            "conditionId": f"0x{start}", "clobTokenIds": json.dumps([f"U{start}", f"D{start}"]),
            "outcomes": '["Up", "Down"]', "outcomePrices": '["1", "0"]' if up_won else '["0", "1"]',
            "eventStartTime": _iso(start), "endDate": _iso(start + duration), "closed": True,
            "orderPriceMinTickSize": 0.01, "orderMinSize": 5,
            "feeSchedule": {"rate": 0.05, "exponent": 1, "takerOnly": True, "rebateRate": 0.2},
        }],
    }


class FakeGamma:
    """Answers like Gamma: closed events whose start falls in [lo, hi), plus one stray outside it."""

    def __init__(self, skip_official_before=None):
        self.calls = []
        self.skip_official_before = skip_official_before

    def __call__(self, slug, lo, hi):
        self.calls.append((slug, lo, hi))
        assert slug == "btc-up-or-down-5m"
        start, end = int(lo.timestamp()), int(hi.timestamp())
        events = [_event("btc", t, official=not self.skip_official_before or t >= self.skip_official_before)
                  for t in range(start - start % 300, end, 300) if t >= start]
        assert len(events) < 100
        return events + [_event("btc", end + 300)]  # outside the block: must be ignored


def test_block_sizes_stay_under_the_page_cap():
    assert block_hours(BTC5) == 8 and block_hours(SeriesSpec.parse("btc-15m")) == 24
    assert SeriesSpec.parse("eth-15m").gamma_slug == "eth-up-or-down-15m"
    lo = datetime(2026, 1, 1, tzinfo=UTC)
    parts = blocks(lo, lo + timedelta(days=1, hours=3), 8)
    assert parts[0] == (lo, lo + timedelta(hours=8)) and parts[-1][1] == lo + timedelta(days=1, hours=3)
    assert all(a[1] == b[0] for a, b in zip(parts, parts[1:]))  # no gaps
    assert month_starts(datetime(2025, 12, 18, tzinfo=UTC), datetime(2026, 2, 2, tzinfo=UTC)) == [
        datetime(2025, 12, 1, tzinfo=UTC), datetime(2026, 1, 1, tzinfo=UTC), datetime(2026, 2, 1, tzinfo=UTC)]


def test_import_writes_markets_and_official_outcomes(tmp_path):
    gamma = FakeGamma()
    until = datetime(2026, 1, 3, tzinfo=UTC)
    (s,) = import_markets(tmp_path, [BTC5], datetime(2026, 1, 1, tzinfo=UTC), until, fetch=gamma, workers=2)

    assert (s.markets, s.resolved, s.with_official_prices, s.official_agrees) == (576, 576, 576, 576)
    assert s.months_fetched == 1 and s.rules == {"twap": 576}
    assert s.expected_windows == 576  # 2 days of 5-minute windows, no gaps
    assert len(gamma.calls) == 6  # 8-hour blocks

    markets = read_table(tmp_path, "markets").table.to_pylist()
    res = read_table(tmp_path, "resolutions").table.to_pylist()
    first = min(markets, key=lambda m: m["start_ns"])
    assert first["slug"] == "btc-updown-5m-1767225600" and first["series"] == "btc-5m"
    assert first["ts_recv_ns"] == first["start_ns"] - 300 * 1_000_000_000  # seen one window ahead
    r = next(x for x in res if x["slug"] == first["slug"])
    assert r["ts_recv_ns"] == r["end_ns"] == first["end_ns"]
    assert r["final_price"] - r["price_to_beat"] == (5.0 if r["up_price"] == 1.0 else -5.0)
    assert "576" in format_summary([s]) and "100.0%" in format_summary([s])


def test_finished_months_are_reused_and_the_current_month_refetched(tmp_path):
    jan, gamma = datetime(2026, 1, 1, tzinfo=UTC), FakeGamma()
    import_markets(tmp_path, [BTC5], jan, datetime(2026, 1, 1, 8, tzinfo=UTC), fetch=gamma)
    assert len(gamma.calls) == 1  # January still running: fetched

    gamma2 = FakeGamma()
    (s,) = import_markets(tmp_path, [BTC5], jan, datetime(2026, 2, 1, 8, tzinfo=UTC), fetch=gamma2)
    assert s.months_fetched == 2  # January was unfinished last time, so it is fetched again; plus February
    gamma3 = FakeGamma()
    (s,) = import_markets(tmp_path, [BTC5], jan, datetime(2026, 2, 3, tzinfo=UTC), fetch=gamma3)
    assert (s.months_cached, s.months_fetched) == (1, 1)  # January is finished and on disk now
    assert all(lo >= datetime(2026, 2, 1, tzinfo=UTC) for _, lo, _ in gamma3.calls)
    assert s.markets == 31 * 288 + 2 * 288


def test_markets_without_official_prices_keep_nan(tmp_path):
    cut = int(datetime(2026, 1, 1, 12, tzinfo=UTC).timestamp())
    gamma = FakeGamma(skip_official_before=cut)
    (s,) = import_markets(tmp_path, [BTC5], datetime(2026, 1, 1, tzinfo=UTC),
                          datetime(2026, 1, 2, tzinfo=UTC), fetch=gamma)
    assert s.resolved == 288 and s.with_official_prices == 144
    rows = read_table(tmp_path, "resolutions").table.to_pylist()
    assert sum(math.isnan(r["price_to_beat"]) for r in rows) == 144


def test_imported_files_replay_in_time_order(tmp_path):
    for asset in ("eth", "btc"):  # eth file name sorts before btc for the same month
        spec = SeriesSpec.parse(f"{asset}-5m")

        def fetch(slug, lo, hi, a=asset):
            start, end = int(lo.timestamp()), int(hi.timestamp())
            return [_event(a, t) for t in range(start, end, 300)]

        import_markets(tmp_path, [spec], datetime(2026, 1, 1, tzinfo=UTC),
                       datetime(2026, 1, 1, 2, tzinfo=UTC), fetch=fetch)
    items = list(load_stream(tmp_path))
    stamps = [ts for ts, _, _ in items]
    assert stamps == sorted(stamps)
    kinds = {type(ev) for _, _, ev in items}
    assert kinds == {MarketMeta, Resolution}
