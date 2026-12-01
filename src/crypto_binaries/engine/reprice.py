"""Reprice a recording offline with any set of fair-value models.

Live recording only logs the models that existed at the time. ``reprice``
replays a recording through the predictor exactly as it would have run live,
with whichever models you choose, all priced at the same moments, and writes
the predictions next to copies of the market details and outcomes. Point
``cbin calibrate`` at the output to compare the models on identical events.

The output goes to its own folder so offline predictions never mix with the
ones logged live.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from pathlib import Path

from crypto_binaries.marketdata.book import BookStore
from crypto_binaries.core.bus import Bus
from crypto_binaries.core.events import BookEvent, MarketMeta, Prediction, Resolution
from crypto_binaries.models.fairvalue import MODELS, FairValuePredictor, ModelSpec
from crypto_binaries.storage.writer import ParquetSink
from crypto_binaries.core.clock import SimLoop
from crypto_binaries.engine.replay import StreamFilter, load_stream


@dataclass(frozen=True)
class RepriceResult:
    out: Path
    events_replayed: int
    predictions: int
    markets: int
    resolutions: int
    wall_s: float


def resolve_models(ids: list[str] | None) -> tuple[ModelSpec, ...]:
    if not ids:
        return MODELS
    known = {m.id: m for m in MODELS}
    unknown = [i for i in ids if i not in known]
    if unknown:
        raise ValueError(f"unknown models {unknown}; choose from {sorted(known)}")
    return tuple(known[i] for i in ids)


def reprice(
    root: str | Path,
    out: str | Path,
    *,
    models: tuple[ModelSpec, ...] = MODELS,
    series: tuple[str, ...] = (),
    every_s: float = 5.0,
) -> RepriceResult:
    root, out = Path(root), Path(out)
    if out.resolve() == root.resolve():
        raise ValueError("write repriced predictions to a different folder than the recording")
    if out.exists() and any(out.iterdir()):
        raise ValueError(f"{out} already has files; choose an empty or new folder")

    started = time.perf_counter()
    bus = Bus()
    loop = SimLoop(bus)
    books = BookStore()
    bus.subscribe(books, BookEvent)
    predictor = FairValuePredictor(bus, books, models=models, every_s=every_s)

    sink = ParquetSink(out, rotate_s=10**9)  # one file per table
    counts = {"predictions": 0, "markets": 0, "resolutions": 0}

    def keep(ev) -> None:
        sink(ev)
        key = {Prediction: "predictions", MarketMeta: "markets", Resolution: "resolutions"}[type(ev)]
        counts[key] += 1

    bus.subscribe(keep, Prediction, MarketMeta, Resolution)

    def tick(now_ns: int) -> None:
        for prediction in predictor.predict(now_ns):
            bus.publish(prediction)

    loop.every(every_s, tick)
    flt = StreamFilter(series=frozenset(series) if series else None, up_book_only=True)
    loop.run(load_stream(root, flt))
    sink.flush()
    sink.close()
    return RepriceResult(
        out=out,
        events_replayed=loop.events,
        wall_s=time.perf_counter() - started,
        **counts,
    )
