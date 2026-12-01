"""Import Binance 1-second spot prices from Binance's free public archive.

Source: https://data.binance.vision (spot klines, 1 s interval). Finished
months come as one monthly file; the current month as daily files. Every
download is checked against Binance's published SHA-256 checksum.

Each 1-second candle becomes one row in the ``prices`` table:
``PriceTick(venue="binance", kind="spot", asset=..., price=<close>)`` stamped
at the end of that second (when the close was known). Files are written per
month and asset, sorted by time:

    <out>/prices/prices-YYYYMM-binance-<ASSET>.parquet

Finished months already on disk are skipped on later runs.
"""

from __future__ import annotations

import hashlib
import io
import logging
import zipfile
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import httpx
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

from crypto_binaries.core.events import PriceTick
from crypto_binaries.core.timeutil import month_start, month_starts, next_month
from crypto_binaries.storage.writer import arrow_schema

log = logging.getLogger(__name__)

ARCHIVE = "https://data.binance.vision/data/spot"
KLINE_COLUMNS = [
    "open_time", "open", "high", "low", "close", "volume", "close_time",
    "quote_volume", "trades", "taker_buy_base", "taker_buy_quote", "ignore",
]

Download = Callable[[str], bytes | None]


def monthly_url(symbol: str, month: datetime) -> str:
    return f"{ARCHIVE}/monthly/klines/{symbol}/1s/{symbol}-1s-{month:%Y-%m}.zip"


def daily_url(symbol: str, day: date) -> str:
    return f"{ARCHIVE}/daily/klines/{symbol}/1s/{symbol}-1s-{day:%Y-%m-%d}.zip"


class ArchiveDownloader:
    """GET an archive file and verify its checksum. Returns None if Binance has not published it."""

    def __init__(self, client: httpx.Client | None = None) -> None:
        self.client = client or httpx.Client(timeout=300.0, follow_redirects=True)

    def __call__(self, url: str) -> bytes | None:
        resp = self.client.get(url)
        if resp.status_code == 404:
            return None
        resp.raise_for_status()
        expected = self.client.get(url + ".CHECKSUM")
        expected.raise_for_status()
        want = expected.text.split()[0].lower()
        got = hashlib.sha256(resp.content).hexdigest()
        if got != want:
            raise RuntimeError(f"checksum mismatch for {url}")
        return resp.content


def klines_to_prices(zip_bytes: bytes, asset: str) -> pa.Table:
    """One archive zip -> a PriceTick-shaped table of 1-second closes, sorted by time."""
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as z:
        raw = z.read(z.namelist()[0])
    first = raw.split(b"\n", 1)[0]
    header = not first[:1].isdigit()
    table = pacsv.read_csv(
        io.BytesIO(raw),
        read_options=pacsv.ReadOptions(column_names=None if header else KLINE_COLUMNS, skip_rows=0),
        convert_options=pacsv.ConvertOptions(include_columns=["open_time", "close"],
                                             column_types={"open_time": pa.int64(), "close": pa.float64()}),
    )
    open_time = table.column("open_time")
    # Spot archives switched from milliseconds to microseconds in 2025; handle both.
    biggest = pc.max(open_time).as_py() or 0
    to_ns = 1_000 if biggest > 10**15 else 1_000_000
    ts = pc.add(pc.multiply(open_time, to_ns), 1_000_000_000)  # stamp at the end of the second
    n = table.num_rows
    nan = pa.repeat(pa.scalar(float("nan")), n)
    out = pa.table(
        {
            "venue": pa.repeat(pa.scalar("binance"), n),
            "kind": pa.repeat(pa.scalar("spot"), n),
            "asset": pa.repeat(pa.scalar(asset), n),
            "ts_exch_ns": ts,
            "ts_recv_ns": ts,
            "price": table.column("close"),
            "bid": nan,
            "ask": nan,
            "bid_size": nan,
            "ask_size": nan,
        },
        schema=arrow_schema(PriceTick),
    )
    return out.sort_by("ts_exch_ns")


@dataclass
class BinanceSummary:
    symbol: str
    months_fetched: int = 0
    months_cached: int = 0
    seconds: int = 0
    missing_days: list[str] | None = None


def import_binance(
    out: str | Path,
    symbol: str,
    since: datetime,
    until: datetime | None = None,
    *,
    asset: str | None = None,
    download: Download | None = None,
    progress: Callable[[str], None] | None = None,
) -> BinanceSummary:
    out = Path(out)
    until = until or datetime.now(timezone.utc)
    asset = (asset or symbol.removesuffix("USDT")).upper()
    download = download or ArchiveDownloader()
    say = progress or (lambda msg: None)
    summary = BinanceSummary(symbol=symbol, missing_days=[])
    for month in month_starts(month_start(since), until):
        path = out / "prices" / f"prices-{month:%Y%m}-binance-{asset}.parquet"
        finished = next_month(month) <= until - timedelta(days=1)
        if finished and path.exists():
            summary.months_cached += 1
            summary.seconds += pq.read_metadata(path).num_rows
            continue
        parts: list[pa.Table] = []
        data = download(monthly_url(symbol, month)) if finished else None
        if data is not None:
            parts.append(klines_to_prices(data, asset))
        else:  # current month, or a monthly file not published yet: use daily files
            day = month.date()
            while day < min(next_month(month), until).date():
                daily = download(daily_url(symbol, day))
                if daily is None:
                    summary.missing_days.append(day.isoformat())
                else:
                    parts.append(klines_to_prices(daily, asset))
                day += timedelta(days=1)
        if not parts:
            say(f"{symbol} {month:%Y-%m}: nothing published yet")
            continue
        table = pa.concat_tables(parts).sort_by("ts_exch_ns")
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".tmp")
        pq.write_table(table, tmp, compression="zstd")
        tmp.replace(path)
        summary.months_fetched += 1
        summary.seconds += table.num_rows
        say(f"{symbol} {month:%Y-%m}: {table.num_rows:,} seconds")
    return summary
