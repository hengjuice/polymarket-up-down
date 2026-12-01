"""Price feeds selectable by name (``cbin record --feeds chainlink,binance``).

A feed registers itself with ``@register_feed("name")``. Its constructor must
accept ``(bus, assets)``, where ``assets`` are upper-case codes such as
``"BTC"``. To add a venue, put its feed in ``venues/<venue>/feed.py``, decorate
the class and add the module to ``BUILTIN_FEED_MODULES`` below.

Polymarket's order-book feed is not listed: the market registry opens one per
market as markets appear.
"""

from __future__ import annotations

import importlib
from collections.abc import Callable

from crypto_binaries.venues.base import WsFeed

BUILTIN_FEED_MODULES = (
    "crypto_binaries.venues.chainlink.polybolt",
    "crypto_binaries.venues.binance.feed",
    "crypto_binaries.venues.coinbase.feed",
    "crypto_binaries.venues.hyperliquid.feed",
)

_FEEDS: dict[str, type[WsFeed]] = {}


def register_feed(name: str) -> Callable[[type[WsFeed]], type[WsFeed]]:
    def decorate(cls: type[WsFeed]) -> type[WsFeed]:
        if name in _FEEDS and _FEEDS[name] is not cls:
            raise ValueError(f"feed {name!r} is already registered by {_FEEDS[name].__name__}")
        _FEEDS[name] = cls
        return cls

    return decorate


def available_feeds() -> dict[str, type[WsFeed]]:
    """Every registered feed, by name."""
    for module in BUILTIN_FEED_MODULES:
        importlib.import_module(module)
    return dict(_FEEDS)
