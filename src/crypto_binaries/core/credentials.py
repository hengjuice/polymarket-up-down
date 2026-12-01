"""Credentials from the environment, with a minimal .env loader.

Values are read from environment variables. ``load_dotenv`` fills in any that
are not already set from a ``.env`` file (KEY=value lines; # comments).
Secrets are never logged.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


class MissingCredentials(RuntimeError):
    pass


def load_dotenv(path: str | Path = ".env") -> list[str]:
    """Set unset environment variables from ``path``. Returns the names it set."""
    path = Path(path)
    if not path.exists():
        return []
    loaded = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if "=" not in line or line.lstrip().startswith("#"):
            continue
        key, _, value = line.partition("=")
        key, value = key.strip(), value.strip().strip('"').strip("'")
        if key and value and key not in os.environ:
            os.environ[key] = value
            loaded.append(key)
    return loaded


@dataclass(frozen=True)
class PolyBoltCredentials:
    api_key: str
    api_secret: str
    api_passphrase: str
    chainlink_api_key: str

    NAMES = ("POLYMARKET_API_KEY", "POLYMARKET_API_SECRET", "POLYMARKET_API_PASSPHRASE", "CHAINLINK_API_KEY")

    @classmethod
    def from_env(cls) -> PolyBoltCredentials:
        values = {name: os.environ.get(name, "").strip() for name in cls.NAMES}
        missing = [name for name, value in values.items() if not value]
        if missing:
            raise MissingCredentials(
                f"the chainlink feed needs {', '.join(missing)} in .env or the environment "
                "(see .env.example and scripts/get_clob_creds.py)"
            )
        return cls(*values.values())

    def __repr__(self) -> str:  # never print secrets
        return "PolyBoltCredentials(<redacted>)"
