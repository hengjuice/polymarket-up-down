"""How well does a Binance-based stand-in reproduce Chainlink's settlement prices?

Polymarket publishes the official strike and final price for each market (from
Feb 2026). For each market this rebuilds both from Binance 1-second closes,
following the market's own rule:

- point-rule markets: the stand-in's value at the start and at the end;
- TWAP-rule markets: the average of the stand-in over the 60 s up to and
  including the start, and up to and including the end.

The stand-in is Binance's close, optionally averaged over the last ``k``
seconds (Chainlink is smoothed) and shifted by ``lag`` seconds (positive =
use Binance ``lag`` seconds later than the market time). Each (k, lag) pair is
scored on:

- level error: stand-in strike minus official strike, in basis points. A
  steady offset is expected: Binance quotes USDT, Chainlink USD.
- move error: error in (final - strike), the quantity that decides the
  outcome; the USDT/USD offset cancels out here.
- outcome agreement: how often "stand-in final >= stand-in strike" matches
  the real outcome, overall and for close calls (|official move| < 2 bp).
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pyarrow.compute as pc
import pyarrow.dataset as ds

from crypto_binaries.storage.reader import read_table

SMOOTHING_S = (1, 3, 5, 10, 20)
LAGS_S = (-2, -1, 0, 1, 2)
TWAP_POINTS = 61  # the 60 s up to and including the moment, at 1 Hz
CLOSE_CALL_BP = 2.0


@dataclass(frozen=True)
class Markets:
    start_s: np.ndarray
    end_s: np.ndarray
    twap: np.ndarray  # bool: TWAP-rule market
    strike: np.ndarray
    final: np.ndarray
    up_won: np.ndarray


@dataclass(frozen=True)
class Score:
    k: int
    lag: int
    rule: str
    n: int
    level_bp_median: float
    level_bp_abs_median: float
    move_bp_abs_median: float
    agree: float
    close_n: int
    close_agree: float


def load_markets(root: str | Path, series: str) -> Markets:
    markets = read_table(root, "markets", columns=["slug", "series", "start_ns", "end_ns", "settle_rule"]).table
    res = read_table(root, "resolutions", columns=["slug", "up_price", "price_to_beat", "final_price"]).table
    if markets is None or res is None:
        raise ValueError(f"no imported markets in {root}; run cbin import markets first")
    meta = {r["slug"]: r for r in markets.to_pylist() if r["series"] == series}
    rows = []
    for r in res.to_pylist():
        m = meta.get(r["slug"])
        strike, final = r.get("price_to_beat"), r.get("final_price")
        if m is None or strike is None or final is None or math.isnan(strike) or math.isnan(final):
            continue
        rows.append((m["start_ns"] // 10**9, m["end_ns"] // 10**9, m["settle_rule"] == "twap",
                     strike, final, r["up_price"] == 1.0))
    if not rows:
        raise ValueError(f"no {series} markets with official strike and final prices in {root}")
    cols = list(zip(*rows))
    return Markets(*(np.array(c) for c in cols))


def load_seconds(root: str | Path, asset: str, venue: str = "binance") -> tuple[int, np.ndarray]:
    """Dense per-second price array (forward-filled) and the epoch second of index 0."""
    files = sorted(str(p) for p in (Path(root) / "prices").rglob(f"prices-*-{venue}-{asset}.parquet"))
    if not files:
        raise ValueError(f"no {venue} {asset} prices in {root}; run cbin import binance first")
    table = ds.dataset(files, format="parquet").to_table(columns=["ts_exch_ns", "price"])
    secs = pc.divide(table.column("ts_exch_ns"), 10**9).to_numpy()
    price = table.column("price").to_numpy()
    t0 = int(secs.min())
    dense = np.full(int(secs.max()) - t0 + 1, np.nan)
    dense[secs - t0] = price
    # forward-fill gaps (seconds without a candle)
    idx = np.where(np.isnan(dense), 0, np.arange(dense.size))
    np.maximum.accumulate(idx, out=idx)
    return t0, dense[idx]


def _trailing_mean(x: np.ndarray, k: int) -> np.ndarray:
    if k == 1:
        return x
    c = np.concatenate(([0.0], np.cumsum(x)))
    out = np.full_like(x, np.nan)
    out[k - 1:] = (c[k:] - c[:-k]) / k
    return out


def evaluate(markets: Markets, t0: int, seconds: np.ndarray,
             smoothing: tuple[int, ...] = SMOOTHING_S, lags: tuple[int, ...] = LAGS_S) -> list[Score]:
    scores = []
    margin = max(lags) + TWAP_POINTS + max(smoothing)
    inside = (markets.start_s - t0 - margin >= 0) & (markets.end_s - t0 + margin < seconds.size)
    m = {f: getattr(markets, f)[inside] for f in ("start_s", "end_s", "twap", "strike", "final", "up_won")}
    for k in smoothing:
        proxy = _trailing_mean(seconds, k)
        cum = np.concatenate(([0.0], np.cumsum(np.nan_to_num(proxy))))
        for lag in lags:
            def at(t: np.ndarray) -> np.ndarray:
                return proxy[t - t0 + lag]

            def twap(t: np.ndarray) -> np.ndarray:
                i = t - t0 + lag + 1  # cum index just past t
                return (cum[i] - cum[i - TWAP_POINTS]) / TWAP_POINTS

            strike = np.where(m["twap"], twap(m["start_s"]), at(m["start_s"]))
            final = np.where(m["twap"], twap(m["end_s"]), at(m["end_s"]))
            for rule, mask in (("point", ~m["twap"]), ("twap", m["twap"])):
                if not mask.any():
                    continue
                scores.append(_score(k, lag, rule, strike[mask], final[mask], m, mask))
    return scores


def _score(k: int, lag: int, rule: str, strike: np.ndarray, final: np.ndarray, m: dict, mask: np.ndarray) -> Score:
    off_strike, off_final, won = m["strike"][mask], m["final"][mask], m["up_won"][mask]
    level_bp = (strike - off_strike) / off_strike * 1e4
    off_move_bp = (off_final - off_strike) / off_strike * 1e4
    move_err_bp = ((final - strike) - (off_final - off_strike)) / off_strike * 1e4
    agree = (final >= strike) == won
    close = np.abs(off_move_bp) < CLOSE_CALL_BP
    return Score(
        k=k, lag=lag, rule=rule, n=int(mask.sum()),
        level_bp_median=float(np.median(level_bp)),
        level_bp_abs_median=float(np.median(np.abs(level_bp))),
        move_bp_abs_median=float(np.median(np.abs(move_err_bp))),
        agree=float(agree.mean()),
        close_n=int(close.sum()),
        close_agree=float(agree[close].mean()) if close.any() else math.nan,
    )


def format_scores(scores: list[Score], top: int = 5) -> str:
    lines = []
    for rule in ("point", "twap"):
        rows = sorted((s for s in scores if s.rule == rule), key=lambda s: (s.move_bp_abs_median, -s.agree))
        if not rows:
            continue
        base = next((s for s in rows if s.k == 1 and s.lag == 0), None)
        lines.append(f"{rule.upper()}-rule markets ({rows[0].n:,} with official prices; "
                     f"{rows[0].close_n:,} close calls under {CLOSE_CALL_BP:g} bp):")
        lines.append(f"  {'smooth s':>8}{'lag s':>7}{'level bp':>10}{'|level| bp':>12}"
                     f"{'|move err| bp':>15}{'outcome ok':>12}{'close calls ok':>16}")
        shown = rows[:top] + ([base] if base and base not in rows[:top] else [])
        for s in shown:
            tag = "  <- plain Binance close" if s is base else ""
            lines.append(f"  {s.k:>8}{s.lag:>7}{s.level_bp_median:>+10.2f}{s.level_bp_abs_median:>12.2f}"
                         f"{s.move_bp_abs_median:>15.3f}{s.agree:>12.2%}{s.close_agree:>16.2%}{tag}")
        lines.append("")
    lines.append("level bp: stand-in strike minus official strike (median; Binance quotes USDT, Chainlink USD).")
    lines.append("|move err| bp: median error in (final - strike), what decides the outcome.")
    return "\n".join(lines)
