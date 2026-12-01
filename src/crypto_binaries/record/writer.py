"""Parquet sink: one dataset per event type, rotated on a fixed clock grid.

Layout::

    <root>/<table>/date=YYYY-MM-DD/<table>-YYYYmmddTHHMMSSZ.parquet

The sink is a bus handler. ``__call__`` only appends to an in-memory list, so
the hot path never touches disk. ``run`` swaps the buffers out every
``flush_s`` seconds and writes them as a Parquet row group on a worker thread.
Files rotate every ``rotate_s`` seconds (aligned to the clock, so 300 s files
line up with 5-minute events); a crash loses at most the open file.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import msgspec
import pyarrow as pa
import pyarrow.parquet as pq

log = logging.getLogger(__name__)

_ARROW_TYPES = {int: pa.int64(), float: pa.float64(), str: pa.string(), bool: pa.bool_()}


def arrow_schema(cls: type) -> pa.Schema:
    fields = []
    for f in msgspec.structs.fields(cls):
        if f.type not in _ARROW_TYPES:
            raise TypeError(f"{cls.__name__}.{f.name}: unsupported column type {f.type!r}")
        fields.append(pa.field(f.name, _ARROW_TYPES[f.type], nullable=False))
    return pa.schema(fields)


def write_events(path: Path, cls: type, events: list[Any]) -> None:
    """Write events of one type to a single Parquet file, atomically (temp file, then rename)."""
    schema = arrow_schema(cls)
    table = pa.Table.from_pydict({n: [getattr(e, n) for e in events] for n in schema.names}, schema=schema)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    pq.write_table(table, tmp, compression="zstd")
    tmp.replace(path)


class ParquetSink:
    def __init__(self, root: Path, *, flush_s: float = 2.0, rotate_s: int = 300) -> None:
        self.root = Path(root)
        self.flush_s = flush_s
        self.rotate_s = rotate_s
        self._buffers: dict[type, list[Any]] = defaultdict(list)
        self._schemas: dict[type, pa.Schema] = {}
        self._writers: dict[type, tuple[int, pq.ParquetWriter]] = {}
        self.rows_written: dict[str, int] = defaultdict(int)

    # Bus handler: must stay cheap.
    def __call__(self, event: Any) -> None:
        self._buffers[type(event)].append(event)

    def buffered_rows(self) -> int:
        return sum(len(b) for b in self._buffers.values())

    async def run(self, stop: asyncio.Event) -> None:
        try:
            while not stop.is_set():
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(stop.wait(), timeout=self.flush_s)
                batch = self._swap()
                if batch:
                    await asyncio.to_thread(self._write, batch, time.time())
        finally:
            # Final flush runs synchronously so it also happens on cancellation.
            self._write(self._swap(), time.time())
            self.close()

    def flush(self) -> None:
        """Synchronous flush, for tests and shutdown paths."""
        self._write(self._swap(), time.time())

    def close(self) -> None:
        for _, writer in self._writers.values():
            writer.close()
        self._writers.clear()

    def _swap(self) -> dict[type, list[Any]]:
        batch = {cls: rows for cls, rows in self._buffers.items() if rows}
        self._buffers = defaultdict(list)
        return batch

    def _write(self, batch: dict[type, list[Any]], now: float) -> None:
        for cls, rows in batch.items():
            schema = self._schemas.get(cls)
            if schema is None:
                schema = self._schemas[cls] = arrow_schema(cls)
            columns = {
                name: [getattr(r, name) for r in rows] for name in schema.names
            }
            table = pa.Table.from_pydict(columns, schema=schema)
            self._writer_for(cls, schema, now).write_table(table)
            self.rows_written[cls.TABLE] += len(rows)

    def _writer_for(self, cls: type, schema: pa.Schema, now: float) -> pq.ParquetWriter:
        window = int(now) // self.rotate_s
        current = self._writers.get(cls)
        if current is not None and current[0] == window:
            return current[1]
        if current is not None:
            current[1].close()
        stamp = datetime.fromtimestamp(window * self.rotate_s, tz=timezone.utc)
        directory = self.root / cls.TABLE / f"date={stamp:%Y-%m-%d}"
        directory.mkdir(parents=True, exist_ok=True)
        path = directory / f"{cls.TABLE}-{stamp:%Y%m%dT%H%M%SZ}.parquet"
        n = 1
        while path.exists():  # restarted inside the same window
            path = directory / f"{cls.TABLE}-{stamp:%Y%m%dT%H%M%SZ}-{n}.parquet"
            n += 1
        writer = pq.ParquetWriter(path, schema, compression="zstd")
        self._writers[cls] = (window, writer)
        log.debug("writing %s", path)
        return writer
