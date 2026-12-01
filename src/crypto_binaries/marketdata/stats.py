"""Live feed statistics: message rates and receive latency per venue and stream.

Latency here is ``ts_recv_ns - ts_exch_ns``: network transit plus venue-side
batching plus any local clock skew. It is the number to watch when deciding
where to host and which venue leads.
"""

from __future__ import annotations

from collections import Counter, deque
from typing import Any

from crypto_binaries.core.events import BookEvent, PriceTick, Trade

_TRACKED = (PriceTick, Trade, BookEvent)


class FeedStats:
    def __init__(self, sample_size: int = 5000) -> None:
        self.counts: Counter[str] = Counter()
        self.latency_ms: dict[str, deque[float]] = {}
        self.sample_size = sample_size

    def __call__(self, ev: Any) -> None:
        if not isinstance(ev, _TRACKED):
            return
        key = f"{getattr(ev, 'venue', 'polymarket')}/{ev.TABLE}"
        self.counts[key] += 1
        if ev.ts_exch_ns:
            samples = self.latency_ms.get(key)
            if samples is None:
                samples = self.latency_ms[key] = deque(maxlen=self.sample_size)
            samples.append((ev.ts_recv_ns - ev.ts_exch_ns) / 1e6)

    def report(self, interval_s: float) -> list[str]:
        """One line per stream since the last report; resets the counters."""
        lines = []
        for key in sorted(self.counts):
            rate = self.counts[key] / interval_s if interval_s > 0 else 0.0
            line = f"{key:<26} {rate:8.1f}/s"
            samples = self.latency_ms.get(key)
            if samples:
                ordered = sorted(samples)
                p50 = ordered[len(ordered) // 2]
                p99 = ordered[min(len(ordered) - 1, int(len(ordered) * 0.99))]
                line += f"   latency p50 {p50:8.1f} ms   p99 {p99:8.1f} ms"
                samples.clear()
            lines.append(line)
        self.counts.clear()
        return lines
