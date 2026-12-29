"""The recorder: a live session that only watches and writes to disk (see ``engine/live.py``)."""

from __future__ import annotations

from crypto_binaries.engine.live import LiveConfig, LiveSession


async def run_recorder(cfg: LiveConfig) -> None:
    await LiveSession(cfg).run()
