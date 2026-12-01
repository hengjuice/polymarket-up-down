"""Calibration: score logged predictions against recorded resolutions.

For every model id in the log, three forecasters are scored, plus the market:

- ``<model>``: the model priced under the rule stated in each event's text
  (``p_twap`` for TWAP events, ``p_point`` otherwise). This is the model's
  real forecast.
- ``<model> point`` / ``<model> twap``: both settlement hypotheses on every
  event. Whichever scores better is evidence for how the venue settles.
- ``market mid``: the UP token's mid at the same moment, the bar to beat.

Models are compared row for row: the predictor prices every model at the same
instant, and only instants where every selected model has a row are scored.

Lower Brier score and log loss are better. "Skill vs market" is
``1 - brier_model / brier_market``: positive means the model beat the book.

Predictions within one event are strongly correlated (one outcome, dozens of
rows), so the number of distinct events matters far more than the number of
rows. The report says so when there are too few.
"""

from __future__ import annotations

import math
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path

from crypto_binaries.storage.reader import read_table

TAU_BUCKETS: list[tuple[float, float]] = [
    (0, 30), (30, 60), (60, 120), (120, 300), (300, 900), (900, math.inf)
]
MIN_EVENTS_FOR_CONCLUSIONS = 50
MARKET = "market mid"
_EPS = 1e-4


def brier(ps: Sequence[float], ys: Sequence[float]) -> float:
    if not ps:
        return math.nan
    return sum((p - y) ** 2 for p, y in zip(ps, ys)) / len(ps)


def log_loss(ps: Sequence[float], ys: Sequence[float]) -> float:
    if not ps:
        return math.nan
    total = 0.0
    for p, y in zip(ps, ys):
        p = min(max(p, _EPS), 1.0 - _EPS)
        total -= y * math.log(p) + (1.0 - y) * math.log(1.0 - p)
    return total / len(ps)


@dataclass(frozen=True)
class Bin:
    lo: float
    hi: float
    n: int
    mean_p: float
    freq: float


def reliability(ps: Sequence[float], ys: Sequence[float], bins: int = 10) -> list[Bin]:
    grouped: dict[int, list[tuple[float, float]]] = defaultdict(list)
    for p, y in zip(ps, ys):
        grouped[min(int(p * bins), bins - 1)].append((p, y))
    out = []
    for i in range(bins):
        rows = grouped.get(i, [])
        if not rows:
            continue
        out.append(
            Bin(
                lo=i / bins,
                hi=(i + 1) / bins,
                n=len(rows),
                mean_p=sum(p for p, _ in rows) / len(rows),
                freq=sum(y for _, y in rows) / len(rows),
            )
        )
    return out


@dataclass(frozen=True)
class Scored:
    """One scoring instant: an event, a moment, the outcome, every forecaster's P(UP)."""

    slug: str
    settle_rule: str
    tau_s: float
    up_mid: float
    y: float  # 1.0 if UP won
    p: dict[str, float] = field(default_factory=dict)  # forecaster -> P(UP)


@dataclass
class Loaded:
    rows: list[Scored]
    models: list[str]
    predictions: int = 0
    unresolved_events: int = 0
    unmatched_instants: int = 0  # instants missing a row for some model
    prediction_files_open: int = 0


def load_scored(root: str | Path, models: Sequence[str] | None = None) -> Loaded:
    """Join predictions with resolutions, aligning models on (event, instant)."""
    preds = read_table(root, "predictions")
    res = read_table(root, "resolutions", columns=["slug", "up_price"])
    if preds.table is None:
        return Loaded(rows=[], models=[], prediction_files_open=preds.skipped)
    outcome = {}
    if res.table is not None:
        outcome = {r["slug"]: float(r["up_price"]) for r in res.table.to_pylist()}

    wanted = set(models) if models else None
    instants: dict[tuple[str, int], dict[str, dict]] = defaultdict(dict)
    seen_models: set[str] = set()
    count = 0
    for r in preds.table.to_pylist():
        model = r.get("model") or "unknown"
        if wanted is not None and model not in wanted:
            continue
        count += 1
        seen_models.add(model)
        instants[(r["slug"], r["ts_recv_ns"])][model] = r
    model_list = sorted(seen_models)

    rows: list[Scored] = []
    unresolved: set[str] = set()
    unmatched = 0
    for (slug, _), by_model in instants.items():
        if len(by_model) != len(model_list):
            unmatched += 1
            continue
        y = outcome.get(slug)
        if y is None:
            unresolved.add(slug)
            continue
        first = next(iter(by_model.values()))
        rule = first.get("settle_rule") or "point"
        probs: dict[str, float] = {}
        for model, r in by_model.items():
            probs[model] = r["p_twap"] if rule == "twap" else r["p_point"]
            probs[f"{model} point"] = r["p_point"]
            probs[f"{model} twap"] = r["p_twap"]
        mid = first["up_mid"]
        rows.append(
            Scored(
                slug=slug,
                settle_rule=rule,
                tau_s=first["tau_s"],
                up_mid=mid if mid is not None else math.nan,
                y=y,
                p=probs,
            )
        )
    return Loaded(
        rows=rows,
        models=model_list,
        predictions=count,
        unresolved_events=len(unresolved),
        unmatched_instants=unmatched,
        prediction_files_open=preds.skipped,
    )


def report(loaded: Loaded) -> str:
    rows, models = loaded.rows, loaded.models
    lines: list[str] = []
    events = {r.slug for r in rows}
    lines.append(
        f"Scored {len(rows):,} instants on {len(events)} resolved events for models: "
        f"{', '.join(models) or 'none'}."
    )
    lines.append(
        f"({loaded.predictions:,} prediction rows; {loaded.unresolved_events} events still unresolved; "
        f"{loaded.unmatched_instants} instants skipped because a model had no row; "
        f"{loaded.prediction_files_open} prediction files still open.)"
    )
    if not rows:
        lines.append("Nothing to score yet: record through at least one full window plus its resolution.")
        return "\n".join(lines)
    rules = defaultdict(set)
    for r in rows:
        rules[r.settle_rule].add(r.slug)
    lines.append("Settlement rule by event: " + ", ".join(f"{k}={len(v)}" for k, v in sorted(rules.items())))
    outcomes = {r.slug: r.y for r in rows}
    lines.append(f"UP won {sum(outcomes.values()) / len(outcomes):.0%} of events.")
    if len(events) < MIN_EVENTS_FOR_CONCLUSIONS:
        lines.append(
            f"WARNING: only {len(events)} events. Rows within an event share one outcome, "
            f"so treat these numbers as noise until there are {MIN_EVENTS_FOR_CONCLUSIONS}+ events."
        )

    quoted = [r for r in rows if not math.isnan(r.up_mid)]
    forecasters = [name for m in models for name in (m, f"{m} point", f"{m} twap")]
    lines.append("")
    lines.append(f"Overall, on the {len(quoted):,} instants where the book had a mid:")
    lines.extend(_score_table(quoted, forecasters))

    lines.append("")
    lines.append("Brier by time to expiry (same instants; models under each event's rule):")
    header = f"  {'tau (s)':<10}{'rows':>6}{'events':>8}" + "".join(f"{m:>15}" for m in models) + f"{MARKET:>12}"
    lines.append(header)
    for lo, hi in TAU_BUCKETS:
        sub = [r for r in quoted if lo <= r.tau_s < hi]
        if not sub:
            continue
        ys = [r.y for r in sub]
        label = f"{lo:.0f}-{hi:.0f}" if math.isfinite(hi) else f"{lo:.0f}+"
        line = f"  {label:<10}{len(sub):>6}{len({r.slug for r in sub}):>8}"
        line += "".join(f"{brier([r.p[m] for r in sub], ys):>15.4f}" for m in models)
        line += f"{brier([r.up_mid for r in sub], ys):>12.4f}"
        lines.append(line)

    for m in models:
        lines.append("")
        lines.append(f"Reliability of {m}: predicted P(UP) vs how often UP won:")
        lines.append(f"  {'bin':<11}{'rows':>7}{'mean p':>9}{'UP rate':>9}")
        for b in reliability([r.p[m] for r in rows], [r.y for r in rows]):
            lines.append(f"  {b.lo:.1f}-{b.hi:.1f}    {b.n:>7}{b.mean_p:>9.3f}{b.freq:>9.3f}")
    return "\n".join(lines)


def _score_table(rows: list[Scored], forecasters: list[str]) -> list[str]:
    if not rows:
        return ["  (no rows)"]
    ys = [r.y for r in rows]
    market_brier = brier([r.up_mid for r in rows], ys)
    out = [f"  {'forecaster':<22}{'brier':>9}{'log loss':>10}{'skill vs market':>17}"]
    for name in forecasters:
        ps = [r.p[name] for r in rows]
        b = brier(ps, ys)
        skill = 1.0 - b / market_brier if market_brier > 0 else math.nan
        out.append(f"  {name:<22}{b:>9.4f}{log_loss(ps, ys):>10.4f}{skill:>+17.1%}")
    mids = [r.up_mid for r in rows]
    out.append(f"  {MARKET:<22}{market_brier:>9.4f}{log_loss(mids, ys):>10.4f}{'':>17}")
    return out
