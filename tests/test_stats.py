import pytest

from crypto_binaries.core.events import PriceTick
from crypto_binaries.marketdata.stats import FeedStats


def _stats(**latency_ms):
    stats = FeedStats()
    for venue, values in latency_ms.items():
        for ms in values:
            ts = 1_000_000_000_000
            stats(PriceTick(venue=venue, kind="spot", asset="BTC", ts_exch_ns=ts, ts_recv_ns=ts + int(ms * 1e6),
                            price=1.0))
    return stats


@pytest.mark.parametrize(
    "latency_ms, expected",
    [
        ({"binance": [84, 90], "coinbase": [174, 2000]}, ""),  # normal, with one slow message
        ({"binance": [1407, 1450], "coinbase": [1509, 1900]}, "about 1.4 s fast"),
        ({"binance": [-900, -850], "coinbase": [-800]}, "about 0.9 s slow"),
        ({"binance": [900]}, ""),  # one venue may just be slow
        ({"chainlink": [1500], "coinbase": [1500]}, ""),  # Chainlink is always late
    ],
)
def test_clock_warning(latency_ms, expected):
    warning = _stats(**latency_ms).clock_warning()
    assert (expected in warning) if expected else warning == ""
