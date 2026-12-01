"""Read a recording back as a stream of events, in the order they arrived.

``load_stream`` reads the recorded tables and yields events in the order they
**arrived** (``ts_recv_ns``). Arrival order, not venue time, is what a live
strategy would have seen, so replay cannot peek ahead and keeps real feed
delays (Chainlink arrives ~1.4 s after the exchanges). Feed the stream to a
``core.clock.SimLoop`` to drive a backtest.

Recordings are large (the order book alone is millions of rows an hour), so
the loader reads one Parquet file at a time and filters by series and time
window with vectorized pyarrow operations before building Python objects.
"""

from __future__ import annotations

import heapq
import math
import re
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import msgspec
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from crypto_binaries.core.clock import Item
from crypto_binaries.core.events import BookEvent, MarketMeta, PriceTick, Resolution, Trade
from crypto_binaries.storage.reader import read_table

# Tables replayed, in tie-break order for events stamped in the same
# nanosecond: market details first, resolutions last.
REPLAY_TABLES: tuple[type, ...] = (MarketMeta, PriceTick, Trade, BookEvent, Resolution)

_TYPE_DEFAULTS: dict[type, Any] = {int: 0, float: math.nan, str: "", bool: False}
# Columns added after early recordings were made, with the value to assume.
_COLUMN_DEFAULTS: dict[str, Any] = {"settle_rule": "point"}


# --------------------------------------------------------------------------- loading


@dataclass(frozen=True)
class StreamFilter:
    """Restrict a replay to some series and/or a time window."""

    series: frozenset[str] | None = None  # e.g. {"btc-5m"}; None = everything recorded
    start_ns: int | None = None
    end_ns: int | None = None
    up_book_only: bool = False  # replay only UP-token books (enough for the UP mid; halves the rows)


@dataclass
class _Scope:
    """What the filter means in terms of row values, resolved from the markets table."""

    assets: set[str] | None = None
    tokens: set[str] | None = None
    slugs: set[str] | None = None
    series: set[str] | None = None
    book_tokens: set[str] | None = None  # None = every token's book


def load_stream(root: str | Path, flt: StreamFilter | None = None) -> Iterator[Item]:
    """Yield ``(ts_recv_ns, priority, event)`` for every replayed table, merged in arrival order."""
    flt = flt or StreamFilter()
    scope = _resolve_scope(Path(root), flt)
    iterators = [
        _iter_table(Path(root), cls, REPLAY_TABLES.index(cls), flt, scope) for cls in REPLAY_TABLES
    ]
    return heapq.merge(*iterators, key=lambda item: (item[0], item[1]))


def _resolve_scope(root: Path, flt: StreamFilter) -> _Scope:
    if flt.series is None and not flt.up_book_only:
        return _Scope()
    markets = read_table(root, "markets").table
    rows = markets.to_pylist() if markets is not None else []
    scope = _Scope()
    if flt.series is not None:
        scope = _Scope(assets=set(), tokens=set(), slugs=set(), series=set(flt.series))
        for row in rows:
            if row["series"] in flt.series:
                scope.assets.add(row["asset"])
                scope.tokens.update((row["up_token"], row["down_token"]))
                scope.slugs.add(row["slug"])
        scope.book_tokens = set(scope.tokens)
    if flt.up_book_only:
        ups = {row["up_token"] for row in rows if flt.series is None or row["series"] in flt.series}
        scope.book_tokens = ups
    return scope


# Small tables are read whole and sorted, so their files may be laid out in any
# order (imported history is split by month and series, not by time).
_SMALL_TABLES = (MarketMeta, Resolution)


def _iter_table(root: Path, cls: type, priority: int, flt: StreamFilter, scope: _Scope) -> Iterator[Item]:
    if cls in _SMALL_TABLES:
        items = [item for path in _ordered_files(root / cls.TABLE) for item in _read_file(path, cls, priority, flt, scope)]
        items.sort(key=lambda item: item[0])
        yield from items
        return
    for path in _ordered_files(root / cls.TABLE):
        yield from _read_file(path, cls, priority, flt, scope)


def _read_file(path: Path, cls: type, priority: int, flt: StreamFilter, scope: _Scope) -> Iterator[Item]:
    defaults = _defaults(cls)
    names = list(defaults)
    try:
        table = pq.ParquetFile(path).read()
    except Exception:  # noqa: BLE001 - file still being written
        return
    table = _apply_filters(table, cls, flt, scope)
    if table.num_rows == 0:
        return
    table = table.sort_by("ts_recv_ns")
    present = set(table.column_names)
    columns = {n: table.column(n).to_pylist() for n in names if n in present}
    for i in range(table.num_rows):
        kwargs = {}
        for n in names:
            v = columns[n][i] if n in columns else None
            kwargs[n] = defaults[n] if v is None else v
        yield kwargs["ts_recv_ns"], priority, cls(**kwargs)


def _apply_filters(table: pa.Table, cls: type, flt: StreamFilter, scope: _Scope) -> pa.Table:
    ts = table.column("ts_recv_ns")
    mask = None
    if flt.start_ns is not None:
        mask = pc.greater_equal(ts, flt.start_ns)
    if flt.end_ns is not None:
        upper = pc.less(ts, flt.end_ns)
        mask = upper if mask is None else pc.and_(mask, upper)
    if mask is not None:
        table = table.filter(mask)
    if cls is BookEvent and scope.book_tokens is not None:
        return table.filter(pc.is_in(table.column("asset_id"), pa.array(sorted(scope.book_tokens))))
    if scope.series is None:
        return table
    if cls is MarketMeta:
        return table.filter(pc.is_in(table.column("series"), pa.array(sorted(scope.series))))
    if cls is Resolution:
        return table.filter(pc.is_in(table.column("slug"), pa.array(sorted(scope.slugs))))
    if cls is PriceTick:
        return table.filter(pc.is_in(table.column("asset"), pa.array(sorted(scope.assets))))
    if cls is Trade:
        keep = pc.or_(
            pc.and_(pc.not_equal(table.column("venue"), "polymarket"),
                    pc.is_in(table.column("asset"), pa.array(sorted(scope.assets)))),
            pc.is_in(table.column("asset"), pa.array(sorted(scope.tokens))),
        )
        return table.filter(keep)
    return table


def _defaults(cls: type) -> dict[str, Any]:
    out = {}
    for f in msgspec.structs.fields(cls):
        if f.default is not msgspec.NODEFAULT:
            out[f.name] = f.default
        else:
            out[f.name] = _COLUMN_DEFAULTS.get(f.name, _TYPE_DEFAULTS[f.type])
    return out


_STAMP = re.compile(r"-(\d{8}T\d{6}Z)(?:-(\d+))?$")


def _ordered_files(directory: Path) -> list[Path]:
    """Recorder files in write order: by window stamp, then restart suffix (``-1``, ``-2``)."""

    def key(p: Path) -> tuple[str, int, str]:
        m = _STAMP.search(p.stem)
        if not m:
            return ("", 0, p.name)
        return (m.group(1), int(m.group(2) or 0), p.name)

    return sorted(directory.rglob("*.parquet"), key=key)
