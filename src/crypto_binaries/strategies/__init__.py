"""Strategies selectable from the CLI by name."""

from crypto_binaries.strategies.fair_value_taker import FairValueTaker, FairValueTakerConfig

STRATEGIES = {
    FairValueTaker.name: FairValueTaker,
}

__all__ = ["STRATEGIES", "FairValueTaker", "FairValueTakerConfig"]
