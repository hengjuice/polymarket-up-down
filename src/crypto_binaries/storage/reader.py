"""Read recorded tables back, tolerating schema changes and files still being written.

- Files written by different versions may have different columns. Schemas are
  unified, and missing columns come back as nulls.
- A file the recorder still has open has no Parquet footer yet and cannot be
  read; it is skipped, and ``skipped`` reports how many.
- Hive ``date=`` directories are not turned into a column.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq


@dataclass
class TableRead:
    table: pa.Table | None
    files: int
    skipped: int


def read_table(root: str | Path, name: str, columns: list[str] | None = None) -> TableRead:
    files = sorted((Path(root) / name).rglob("*.parquet"))
    readable: list[str] = []
    schemas: list[pa.Schema] = []
    for f in files:
        try:
            schemas.append(pq.read_schema(f))
        except Exception:  # noqa: BLE001 - open or truncated file
            continue
        readable.append(str(f))
    skipped = len(files) - len(readable)
    if not readable:
        return TableRead(table=None, files=len(files), skipped=skipped)
    schema = pa.unify_schemas(schemas, promote_options="permissive")
    dataset = ds.dataset(readable, schema=schema, format="parquet")
    if columns is not None:
        columns = [c for c in columns if c in schema.names]
    return TableRead(table=dataset.to_table(columns=columns), files=len(files), skipped=skipped)
