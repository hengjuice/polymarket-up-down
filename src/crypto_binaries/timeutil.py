"""Timestamp conversions. Everything internal is integer nanoseconds since epoch."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_US = timedelta(microseconds=1)


def ms_to_ns(value: Any) -> int:
    """Millisecond epoch (int, float or numeric string) -> ns. Returns 0 if unparseable."""
    if value is None or value == "":
        return 0
    try:
        return int(value) * 1_000_000
    except (TypeError, ValueError):
        try:
            return int(float(value) * 1_000_000)
        except (TypeError, ValueError):
            return 0


def iso_to_ns(value: Any) -> int:
    """ISO-8601 string (``Z`` suffix allowed) -> ns, exact to the microsecond. 0 if unparseable."""
    if not value:
        return 0
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return 0
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return ((dt - _EPOCH) // _US) * 1000
