"""Import every Polymarket trade for past markets (Data API v2).

Reads the markets already imported by ``cbin import markets`` and fetches all
trades of each one from ``https://data-api.polymarket.com/v2/trades`` (one
market per request, up to 1,000 trades per page, following ``next_cursor``).
``every`` keeps one market in N, a systematic sample that is plenty for
grading a model and cuts the request count accordingly. A 5-minute BTC market
has about 1,000–4,000 trades (2–4 requests, ~1–2 s), and the API serves about
1.5 markets a second, so a full year is several hours: ``--every 16`` (about
4,400 markets) takes under an hour.

Writes one file per month and series, in the recorder's ``trades`` format:

    <out>/trades/trades-YYYYMM-polymarket-<series>.parquet

Each row is ``Trade(venue="polymarket", kind="binary", asset=<token id>)``.
The API stamps trades to the second. Finished months on disk are skipped.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx

from crypto_binaries.core.events import Trade
from crypto_binaries.core.timeutil import month_start, month_starts, next_month
from crypto_binaries.storage.reader import read_table
from crypto_binaries.storage.writer import write_events

log = logging.getLogger(__name__)

TRADES_URL = "https://data-api.polymarket.com/v2/trades"
PAGE = 1000
_NS = 1_000_000_000

FetchTrades = Callable[[str], list[dict[str, Any]]]


class TradesFetcher:
    """All trades of one market (condition id), following cursors, with retries."""

    def __init__(self, client: httpx.Client | None = None, retries: int = 5, max_pages: int = 200) -> None:
        self.client = client or httpx.Client(timeout=60.0)
        self.retries = retries
        self.max_pages = max_pages

    def __call__(self, condition_id: str) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        params: dict[str, Any] = {"condition_id": condition_id, "limit": PAGE}
        for _ in range(self.max_pages):
            body = self._get(params)
            rows.extend(body.get("data") or [])
            cursor = (body.get("pagination") or {}).get("next_cursor")
            if not cursor or not body.get("data"):
                return rows
            params["cursor"] = cursor
        log.warning("%s: stopped after %d pages", condition_id, self.max_pages)
        return rows

    def _get(self, params: dict[str, Any]) -> dict[str, Any]:
        delay = 1.0
        for attempt in range(self.retries):
            try:
                resp = self.client.get(TRADES_URL, params=params)
                if resp.status_code == 200:
                    return resp.json()
                if resp.status_code not in (429, 500, 502, 503, 504):
                    raise RuntimeError(f"trades API answered {resp.status_code}: {resp.text[:200]}")
            except httpx.TransportError as exc:
                if attempt == self.retries - 1:
                    raise RuntimeError(f"trades API unreachable: {exc}") from exc
            time.sleep(delay)
            delay = min(delay * 2, 30.0)
        raise RuntimeError("trades API kept failing")


def to_trades(rows: list[dict[str, Any]]) -> list[Trade]:
    out = []
    for r in rows:
        ts = int(r["timestamp"]) * _NS
        out.append(
            Trade(
                venue="polymarket",
                kind="binary",
                asset=str(r["token_id"]),
                ts_exch_ns=ts,
                ts_recv_ns=ts,
                price=float(r["price"]),
                size=float(r["size"]),
                side=str(r.get("side") or "").lower(),
                # The transaction hash is a long unique string that made up most of the file
                # size and is not used for grading, so it is not kept.
                trade_id="",
            )
        )
    out.sort(key=lambda t: t.ts_exch_ns)
    return out


@dataclass
class TradesSummary:
    series: str
    months_fetched: int = 0
    months_cached: int = 0
    markets: int = 0
    trades: int = 0


def import_trades(
    out: str | Path,
    series: str,
    since: datetime,
    until: datetime | None = None,
    *,
    every: int = 1,
    official_only: bool = True,
    fetch: FetchTrades | None = None,
    workers: int = 8,
    progress: Callable[[str], None] | None = None,
) -> TradesSummary:
    out = Path(out)
    until = until or datetime.now(timezone.utc)
    fetch = fetch or TradesFetcher()
    say = progress or (lambda msg: None)
    markets = _markets_by_month(out, series, official_only)
    summary = TradesSummary(series=series)
    for month in month_starts(month_start(since), until):
        path = out / "trades" / f"trades-{month:%Y%m}-polymarket-{series}.parquet"
        finished = next_month(month) + timedelta(days=1) < until
        if finished and path.exists():
            summary.months_cached += 1
            continue
        chosen = [m for i, m in enumerate(markets.get(month, [])) if i % every == 0]
        chosen = [m for m in chosen if m["end_ns"] <= until.timestamp() * _NS]
        if not chosen:
            continue
        with ThreadPoolExecutor(max_workers=workers) as pool:
            pages = list(pool.map(lambda m: fetch(m["condition_id"]), chosen))
        trades = to_trades([row for rows in pages for row in rows])
        write_events(path, Trade, trades)
        summary.months_fetched += 1
        summary.markets += len(chosen)
        summary.trades += len(trades)
        say(f"{series} {month:%Y-%m}: {len(trades):,} trades in {len(chosen):,} markets")
    return summary


def _markets_by_month(root: Path, series: str, official_only: bool) -> dict[datetime, list[dict[str, Any]]]:
    markets = read_table(root, "markets", columns=["slug", "series", "condition_id", "start_ns", "end_ns"]).table
    if markets is None:
        raise ValueError(f"no imported markets in {root}; run cbin import markets first")
    keep = None
    if official_only:
        res = read_table(root, "resolutions", columns=["slug", "price_to_beat"]).table
        keep = {r["slug"] for r in (res.to_pylist() if res is not None else [])
                if r.get("price_to_beat") is not None and r["price_to_beat"] == r["price_to_beat"]}
    by_month: dict[datetime, list[dict[str, Any]]] = {}
    for m in sorted((m for m in markets.to_pylist() if m["series"] == series), key=lambda m: m["start_ns"]):
        if keep is not None and m["slug"] not in keep:
            continue
        start = datetime.fromtimestamp(m["start_ns"] / _NS, timezone.utc)
        by_month.setdefault(month_start(start), []).append(m)
    return by_month
