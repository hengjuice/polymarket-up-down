"""Small helpers shared by the command modules."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path


def csv(text: str | None) -> list[str]:
    """Split a comma-separated option, dropping blanks."""
    return [part.strip() for part in (text or "").split(",") if part.strip()]


def day(text: str) -> datetime:
    """Parse YYYY-MM-DD as midnight UTC."""
    return datetime.strptime(text, "%Y-%m-%d").replace(tzinfo=timezone.utc)


def existing_dir(text: str) -> Path:
    path = Path(text)
    if not path.exists():
        raise SystemExit(f"{path} does not exist")
    return path
