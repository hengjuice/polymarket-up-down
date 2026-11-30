"""Calibration: score logged predictions against recorded resolutions.

Three forecasters are scored on the same rows:

- ``model (rule)``: the model priced under the rule stated in each event's
  text (``p_twap`` for TWAP events, ``p_point`` otherwise). This is the
  model's real forecast.
- ``model point`` / ``model twap``: both hypotheses on every event. Whichever
  scores better is evidence for how the venue actually settles.
- ``market mid``: the UP token's mid at the same moment, the bar to beat.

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
from dataclasses import dataclass
from pathlib import Path

from crypto_binaries.record.reader import read_table

TAU_BUCKETS: list[tuple[float, float]] = [
    (0, 30), (30, 60), (60, 120), (120, 300), (300, 900), (900, math.inf)
]
MIN_EVENTS_FOR_CONCLUSIONS = 50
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
    slug: str
    settle_rule: str
    tau_s: float
    p_rule: float
    p_point: float
    p_twap: float
    up_mid: float
    y: float  # 1.0 if UP won


def load_scored(root: str | Path, model: str | None = None) -> tuple[list[Scored], dict[str, int]]:
    """Join predictions with resolutions. Returns rows and a few counts for the header."""
    preds = read_table(root, "predictions")
    res = read_table(root, "resolutions", columns=["slug", "up_price"])
    counts = {
        "prediction_files_open": preds.skipped,
        "predictions": 0,
        "unresolved_events": 0,
    }
    if preds.table is None:
        return [], counts
    outcome = {}
    if res.table is not None:
        outcome = {r["slug"]: float(r["up_price"]) for r in res.table.to_pylist()}
    rows: list[Scored] = []
    unresolved: set[str] = set()
    for r in preds.table.to_pylist():
        if model and r.get("model") != model:
            continue
        counts["predictions"] += 1
        y = outcome.get(r["slug"])
        if y is None:
            unresolved.add(r["slug"])
            continue
        rule = r.get("settle_rule") or "point"
        rows.append(
            Scored(
                slug=r["slug"],
                settle_rule=rule,
                tau_s=r["tau_s"],
                p_rule=r["p_twap"] if rule == "twap" else r["p_point"],
                p_point=r["p_point"],
                p_twap=r["p_twap"],
                up_mid=r["up_mid"] if r["up_mid"] is not None else math.nan,
                y=y,
            )
        )
    counts["unresolved_events"] = len(unresolved)
    return rows, counts


def report(rows: list[Scored], counts: dict[str, int] | None = None) -> str:
    counts = counts or {}
    lines: list[str] = []
    events = {r.slug for r in rows}
    lines.append(
        f"Scored {len(rows):,} predictions on {len(events)} resolved events "
        f"({counts.get('unresolved_events', 0)} events still unresolved, "
        f"{counts.get('prediction_files_open', 0)} prediction files still open)."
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
    lines.append("")
    lines.append(f"Overall, on the {len(quoted):,} rows where the book had a mid:")
    lines.extend(_score_table(quoted))

    lines.append("")
    lines.append("Brier by time to expiry (same rows):")
    lines.append(f"  {'tau (s)':<12}{'rows':>7}{'events':>8}{'model':>9}{'point':>9}{'twap':>9}{'market':>9}")
    for lo, hi in TAU_BUCKETS:
        sub = [r for r in quoted if lo <= r.tau_s < hi]
        if not sub:
            continue
        ys = [r.y for r in sub]
        label = f"{lo:.0f}-{hi:.0f}" if math.isfinite(hi) else f"{lo:.0f}+"
        lines.append(
            f"  {label:<12}{len(sub):>7}{len({r.slug for r in sub}):>8}"
            f"{brier([r.p_rule for r in sub], ys):>9.4f}"
            f"{brier([r.p_point for r in sub], ys):>9.4f}"
            f"{brier([r.p_twap for r in sub], ys):>9.4f}"
            f"{brier([r.up_mid for r in sub], ys):>9.4f}"
        )

    lines.append("")
    lines.append("Reliability of model (rule): predicted P(UP) vs how often UP won:")
    lines.append(f"  {'bin':<11}{'rows':>7}{'mean p':>9}{'UP rate':>9}")
    for b in reliability([r.p_rule for r in rows], [r.y for r in rows]):
        lines.append(f"  {b.lo:.1f}-{b.hi:.1f}    {b.n:>7}{b.mean_p:>9.3f}{b.freq:>9.3f}")
    return "\n".join(lines)


def _score_table(rows: list[Scored]) -> list[str]:
    if not rows:
        return ["  (no rows)"]
    ys = [r.y for r in rows]
    forecasters = {
        "model (rule)": [r.p_rule for r in rows],
        "model point": [r.p_point for r in rows],
        "model twap": [r.p_twap for r in rows],
        "market mid": [r.up_mid for r in rows],
    }
    market_brier = brier(forecasters["market mid"], ys)
    out = [f"  {'forecaster':<14}{'brier':>9}{'log loss':>10}{'skill vs market':>17}"]
    for name, ps in forecasters.items():
        b = brier(ps, ys)
        skill = 1.0 - b / market_brier if market_brier > 0 else math.nan
        skill_text = "" if name == "market mid" else f"{skill:+.1%}"
        out.append(f"  {name:<14}{b:>9.4f}{log_loss(ps, ys):>10.4f}{skill_text:>17}")
    return out
