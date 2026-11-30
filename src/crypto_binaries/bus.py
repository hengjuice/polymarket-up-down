"""In-process event bus.

Handlers are plain synchronous callables invoked inline on ``publish``. That
keeps the hot path free of queue hops: a feed parses a message and every
subscriber (recorder buffer, book store, strategy) sees it in the same
event-loop step. Handlers must therefore be cheap and must never block; push
slow work (disk, network) onto a task or thread, as the recorder does.
"""

from __future__ import annotations

import logging
from collections import defaultdict
from collections.abc import Callable
from typing import Any

log = logging.getLogger(__name__)

Handler = Callable[[Any], None]


class Bus:
    def __init__(self) -> None:
        self._by_type: dict[type, list[Handler]] = defaultdict(list)
        self._all: list[Handler] = []
        self.handler_errors = 0

    def subscribe(self, handler: Handler, *types: type) -> None:
        """Subscribe to the given event types, or to everything if none given."""
        if not types:
            self._all.append(handler)
            return
        for t in types:
            self._by_type[t].append(handler)

    def publish(self, event: Any) -> None:
        for handler in self._by_type.get(type(event), ()):
            self._call(handler, event)
        for handler in self._all:
            self._call(handler, event)

    def _call(self, handler: Handler, event: Any) -> None:
        try:
            handler(event)
        except Exception:  # noqa: BLE001 - one bad handler must not kill a feed
            self.handler_errors += 1
            if self.handler_errors <= 5 or self.handler_errors % 1000 == 0:
                log.exception("bus handler %r failed on %s", handler, type(event).__name__)
