"""Strategies selectable by name (``cbin backtest --strategy NAME --set key=value``).

A strategy registers itself with ``@register_strategy``. To add one, create
``strategies/<name>.py`` with a ``Strategy`` subclass (and optionally a
``Config`` dataclass of settings), decorate it, and add the module to
``BUILTIN_STRATEGY_MODULES`` below.
"""

from __future__ import annotations

import dataclasses
import importlib
import typing
from typing import Any

from crypto_binaries.strategies.base import Strategy

BUILTIN_STRATEGY_MODULES = (
    "crypto_binaries.strategies.fair_value_taker",
)

_STRATEGIES: dict[str, type[Strategy]] = {}


def register_strategy(cls: type[Strategy]) -> type[Strategy]:
    existing = _STRATEGIES.get(cls.name)
    if existing is not None and existing is not cls:
        raise ValueError(f"strategy {cls.name!r} is already registered by {existing.__name__}")
    _STRATEGIES[cls.name] = cls
    return cls


def available_strategies() -> dict[str, type[Strategy]]:
    for module in BUILTIN_STRATEGY_MODULES:
        importlib.import_module(module)
    return dict(_STRATEGIES)


def settings(cls: type[Strategy]) -> list[tuple[str, type, Any]]:
    """(name, type, default) for each setting in the strategy's Config."""
    if cls.Config is None:
        return []
    hints = typing.get_type_hints(cls.Config)
    out = []
    for f in dataclasses.fields(cls.Config):
        default = f.default if f.default is not dataclasses.MISSING else None
        out.append((f.name, hints.get(f.name, str), default))
    return out


def build_strategy(name: str, overrides: dict[str, str] | None = None) -> Strategy:
    """Instantiate a strategy, converting ``overrides`` (strings from the CLI) to each setting's type."""
    strategies = available_strategies()
    if name not in strategies:
        raise ValueError(f"unknown strategy {name!r}; choose from {sorted(strategies)}")
    cls = strategies[name]
    overrides = overrides or {}
    if cls.Config is None:
        if overrides:
            raise ValueError(f"strategy {name!r} has no settings")
        return cls()
    types = {n: t for n, t, _ in settings(cls)}
    unknown = sorted(set(overrides) - set(types))
    if unknown:
        raise ValueError(f"unknown settings {unknown} for {name!r}; it has {sorted(types)}")
    values = {k: _convert(v, types[k], k) for k, v in overrides.items()}
    return cls(config=cls.Config(**values))


def parse_overrides(pairs: list[str]) -> dict[str, str]:
    out = {}
    for pair in pairs:
        key, sep, value = pair.partition("=")
        if not sep or not key.strip():
            raise ValueError(f"expected key=value, got {pair!r}")
        out[key.strip()] = value.strip()
    return out


def _convert(value: str, kind: type, name: str) -> Any:
    try:
        if kind is bool:
            if value.lower() in ("1", "true", "yes", "on"):
                return True
            if value.lower() in ("0", "false", "no", "off"):
                return False
            raise ValueError(value)
        return kind(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"setting {name!r} expects {kind.__name__}, got {value!r}") from exc
