"""Strategies: ``base`` defines the interface, ``registry`` finds them by name, one module per strategy."""

from crypto_binaries.strategies.base import Context, Strategy
from crypto_binaries.strategies.fair_value_taker import FairValueTaker, FairValueTakerConfig
from crypto_binaries.strategies.registry import available_strategies, build_strategy, register_strategy

__all__ = [
    "Context",
    "FairValueTaker",
    "FairValueTakerConfig",
    "Strategy",
    "available_strategies",
    "build_strategy",
    "register_strategy",
]
