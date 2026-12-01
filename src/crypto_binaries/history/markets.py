"""Import past markets and their outcomes from Polymarket's Gamma API.

For each series and calendar month it fetches every closed market, in blocks
of start times small enough to stay under Gamma's 100-results-per-request cap,
and writes two files in the recorder's format:

    <out>/markets/markets-YYYYMM-<series>.parquet
    <out>/resolutions/resolutions-YYYYMM-<series>.parquet

Resolutions carry Gamma's official strike and final price (``price_to_beat``,
``final_price``) when it publishes them. Imported rows are stamped so a replay
sees each market one window before it opens and its outcome at its end.

Finished months that already have files are skipped, so an interrupted import
can simply be run again. The current month is always fetched again.
"""

from __future__ import annotations

import logging
import math
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx

from crypto_binaries.events import MarketMeta, Resolution
from crypto_binaries.markets.gamma import GAMMA_URL, parse_market_meta, parse_resolution
from crypto_binaries.markets.registry import SeriesSpec
from crypto_binaries.record.writer import write_events

log = logging.getLogger(__name__)

PAGE_CAP = 100  # Gamma returns at most 100 events per request
_NS = 1_000_000_000

Fetch = Callable[[str, datetime, datetime], list[dict[str, Any]]]


def series_slug(spec: SeriesSpec) -> str:
    return f"{spec.asset}-up-or-down-{spec.duration}"


def block_hours(spec: SeriesSpec) -> int:
    """Largest whole-hour block holding fewer than PAGE_CAP markets (8 h for 5m, 24 h for 15m)."""
    return max(1, int((PAGE_CAP - 4) * spec.duration_s / 3600))


def month_start(d: datetime) -> datetime:
    return datetime(d.year, d.month, 1, tzinfo=timezone.utc)


def next_month(d: datetime) -> datetime:
    return datetime(d.year + (d.month == 12), d.month % 12 + 1, 1, tzinfo=timezone.utc)


def month_starts(since: datetime, until: datetime) -> list[datetime]:
    cur, out = month_start(since), []
    while cur < until:
        out.append(cur)
        cur = next_month(cur)
    return out


def blocks(start: datetime, end: datetime, hours: int) -> list[tuple[datetime, datetime]]:
    """Half-open [lo, hi) blocks covering [start, end)."""
    out, cur = [], start
    while cur < end:
        nxt = min(cur + timedelta(hours=hours), end)
        out.append((cur, nxt))
        cur = nxt
    return out


class GammaFetcher:
    """Fetch closed events of one series whose window starts in [lo, hi), with retries."""

    def __init__(self, client: httpx.Client | None = None, retries: int = 5) -> None:
        self.client = client or httpx.Client(timeout=60.0)
        self.retries = retries

    def __call__(self, slug: str, lo: datetime, hi: datetime) -> list[dict[str, Any]]:
        params = {
            "series_slug": slug,
            "closed": "true",
            "limit": PAGE_CAP,
            "order": "startTime",
            "ascending": "true",
            "start_time_min": lo.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "start_time_max": (hi - timedelta(seconds=1)).strftime("%Y-%m-%dT%H:%M:%SZ"),
        }
        delay = 1.0
        for attempt in range(self.retries):
            try:
                resp = self.client.get(f"{GAMMA_URL}/events", params=params)
                if resp.status_code == 200:
                    return resp.json()
                if resp.status_code not in (429, 500, 502, 503, 504):
                    raise RuntimeError(f"Gamma answered {resp.status_code}: {resp.text[:200]}")
            except httpx.TransportError as exc:
                if attempt == self.retries - 1:
                    raise RuntimeError(f"Gamma unreachable: {exc}") from exc
            time.sleep(delay)
            delay = min(delay * 2, 30.0)
        raise RuntimeError(f"Gamma kept failing for {slug} {lo:%Y-%m-%d %H:%M}")


@dataclass
class SeriesSummary:
    series: str
    months_fetched: int = 0
    months_cached: int = 0
    markets: int = 0
    resolved: int = 0
    with_official_prices: int = 0
    official_agrees: int = 0  # outcome matches final >= strike
    rules: dict[str, int] = field(default_factory=dict)
    first_start: datetime | None = None
    last_start: datetime | None = None

    @property
    def expected_windows(self) -> int:
        if not self.first_start or not self.last_start:
            return 0
        spec = SeriesSpec.parse(self.series)
        return int((self.last_start - self.first_start).total_seconds() // spec.duration_s) + 1


def import_markets(
    out: str | Path,
    series: list[SeriesSpec],
    since: datetime,
    until: datetime | None = None,
    *,
    fetch: Fetch | None = None,
    workers: int = 4,
    progress: Callable[[str], None] | None = None,
) -> list[SeriesSummary]:
    out = Path(out)
    until = until or datetime.now(timezone.utc)
    since = month_start(since)  # whole months only, so a finished month's file is always complete
    fetch = fetch or GammaFetcher()
    say = progress or (lambda msg: None)
    summaries = []
    for spec in series:
        summary = SeriesSummary(series=spec.key)
        for month in month_starts(since, until):
            month_end = next_month(month)
            stamp = f"{month:%Y%m}-{spec.key}"
            m_path = out / "markets" / f"markets-{stamp}.parquet"
            r_path = out / "resolutions" / f"resolutions-{stamp}.parquet"
            finished = month_end + timedelta(days=1) < until
            if finished and m_path.exists() and r_path.exists():
                summary.months_cached += 1
                _tally_existing(summary, m_path, r_path)
                continue
            metas, resolutions = _fetch_month(spec, month, min(month_end, until), fetch, workers)
            write_events(m_path, MarketMeta, metas)
            write_events(r_path, Resolution, resolutions)
            summary.months_fetched += 1
            _tally(summary, metas, resolutions)
            say(f"{spec.key} {month:%Y-%m}: {len(metas)} markets, {len(resolutions)} resolved")
        summaries.append(summary)
    return summaries


def _fetch_month(
    spec: SeriesSpec, lo: datetime, hi: datetime, fetch: Fetch, workers: int
) -> tuple[list[MarketMeta], list[Resolution]]:
    slug = series_slug(spec)
    parts = blocks(lo, hi, block_hours(spec))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        pages = list(pool.map(lambda b: (b, fetch(slug, *b)), parts))
    metas: dict[str, MarketMeta] = {}
    resolutions: dict[str, Resolution] = {}
    for (b_lo, b_hi), events in pages:
        if len(events) >= PAGE_CAP:
            log.warning("%s %s: hit the %d-result cap; some markets may be missing", spec.key, b_lo, PAGE_CAP)
        for event in events:
            meta = parse_market_meta(
                event, series=spec.key, asset=spec.asset, duration_s=spec.duration_s, ts_recv_ns=0
            )
            if meta is None or not (b_lo.timestamp() * _NS <= meta.start_ns < b_hi.timestamp() * _NS):
                continue
            seen_at = meta.start_ns - spec.duration_s * _NS  # as if discovered one window ahead
            metas[meta.slug] = _with(meta, ts_recv_ns=seen_at)
            res = parse_resolution(event, end_ns=meta.end_ns, ts_recv_ns=meta.end_ns)
            if res is not None:
                resolutions[meta.slug] = res
    ordered = sorted(metas.values(), key=lambda m: m.start_ns)
    return ordered, sorted(resolutions.values(), key=lambda r: r.end_ns)


def _with(meta: MarketMeta, **changes: Any) -> MarketMeta:
    import msgspec

    return msgspec.structs.replace(meta, **changes)


def _tally(summary: SeriesSummary, metas: list[MarketMeta], resolutions: list[Resolution]) -> None:
    summary.markets += len(metas)
    summary.resolved += len(resolutions)
    for m in metas:
        summary.rules[m.settle_rule] = summary.rules.get(m.settle_rule, 0) + 1
        start = datetime.fromtimestamp(m.start_ns / _NS, timezone.utc)
        summary.first_start = min(summary.first_start or start, start)
        summary.last_start = max(summary.last_start or start, start)
    for r in resolutions:
        if not (math.isnan(r.price_to_beat) or math.isnan(r.final_price)):
            summary.with_official_prices += 1
            if (r.final_price >= r.price_to_beat) == (r.up_price == 1.0):
                summary.official_agrees += 1


def _tally_existing(summary: SeriesSummary, m_path: Path, r_path: Path) -> None:
    import pyarrow.parquet as pq

    from crypto_binaries.replay import _defaults

    def load(cls: type, path: Path) -> list[Any]:
        defaults = _defaults(cls)
        rows = pq.read_table(path).to_pylist()
        return [cls(**{k: (r.get(k) if r.get(k) is not None else defaults[k]) for k in defaults}) for r in rows]

    _tally(summary, load(MarketMeta, m_path), load(Resolution, r_path))


def format_summary(summaries: list[SeriesSummary]) -> str:
    lines = [
        f"{'series':<10}{'months':>8}{'markets':>9}{'coverage':>10}{'resolved':>10}"
        f"{'official':>10}{'agree':>8}  {'first':<12}{'last':<12}rules",
    ]
    for s in summaries:
        coverage = s.markets / s.expected_windows if s.expected_windows else math.nan
        agree = s.official_agrees / s.with_official_prices if s.with_official_prices else math.nan
        rules = ", ".join(f"{k}={v}" for k, v in sorted(s.rules.items()))
        lines.append(
            f"{s.series:<10}{s.months_fetched + s.months_cached:>8}{s.markets:>9}{_pct(coverage):>10}"
            f"{s.resolved:>10}{s.with_official_prices:>10}{_pct(agree):>8}  "
            f"{_day(s.first_start):<12}{_day(s.last_start):<12}{rules}"
        )
    lines.append("coverage = markets found / 5- or 15-minute windows between the first and last market")
    lines.append("official = resolved markets with Gamma's strike and final price; "
                 "agree = share whose outcome matches final >= strike")
    return "\n".join(lines)


def _pct(x: float) -> str:
    return "-" if math.isnan(x) else f"{x:.1%}"


def _day(d: datetime | None) -> str:
    return d.strftime("%Y-%m-%d") if d else "-"
