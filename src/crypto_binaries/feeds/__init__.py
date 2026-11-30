"""Market-data feeds. Each one normalizes a venue's WebSocket into ``events``."""

from crypto_binaries.feeds.base import WsFeed
from crypto_binaries.feeds.binance import BinancePerpFeed
from crypto_binaries.feeds.chainlink import ChainlinkFeed
from crypto_binaries.feeds.coinbase import CoinbaseFeed
from crypto_binaries.feeds.hyperliquid import HyperliquidFeed
from crypto_binaries.feeds.polymarket import PolymarketMarketFeed

# Underlying-price feeds selectable from the CLI. Polymarket books are opened
# per event by the market registry, not listed here.
UNDERLYING_FEEDS: dict[str, type[WsFeed]] = {
    "chainlink": ChainlinkFeed,
    "binance": BinancePerpFeed,
    "coinbase": CoinbaseFeed,
    "hyperliquid": HyperliquidFeed,
}

__all__ = [
    "UNDERLYING_FEEDS",
    "BinancePerpFeed",
    "ChainlinkFeed",
    "CoinbaseFeed",
    "HyperliquidFeed",
    "PolymarketMarketFeed",
    "WsFeed",
]
