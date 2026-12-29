"""Grade the fair-value model over imported history, against the market's trade prices.

For every market with an official strike, imported trades and Binance
coverage, at moments every 10 s from 290 s to 10 s before the end:

- strike: the official one (Gamma's ``priceToBeat``), exactly;
- current price: Binance's close averaged over 5 s, scaled so that at the
  window start it equals the official strike. This removes the USDT/USD offset
  market by market and leaves Binance's moves as a stand-in for Chainlink's.
  ``price`` picks which moment is used (see ``PRICES``): ``late`` is close to what v3
  sees live, ``latest`` is what v4 aims for;
- volatility: like v3, from overlapping 30 s moves over the previous 20 minutes;
- model: v3's formula, under each market's own settlement rule (point or
  60 s TWAP, using the stand-in's average so far inside the last minute);
- market: the last trade price before that moment (DOWN trades count as
  1 - price), ignored if older than 30 s;
- outcome: the official outcome.

Close calls (official final within 2 bp of the strike) are reported
separately: the stand-in decides about 1 in 10 of them the wrong way.
"""

from __future__ import annotations

import math
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pyarrow.dataset as ds

from crypto_binaries.research.calibration import reliability
from crypto_binaries.research.proxy import load_seconds
from crypto_binaries.storage.reader import read_table

TAUS = np.arange(290, 0, -10)
SMOOTH_S = 5
VOL_HORIZON_S = 30
VOL_WINDOW_S = 1200
TWAP_S = 60
STALE_TRADE_S = 30
CLOSE_CALL_BP = 2.0
TAU_BUCKETS = [(0, 30), (30, 60), (60, 120), (120, 300)]
MIN_MARKETS = 50
PRICES = {  # name -> (seconds averaged, seconds late, description)
    "smoothed": (SMOOTH_S, 0, "Binance 5 s average"),
    "late": (SMOOTH_S, 2, "Binance 5 s average, 2 s late (v3 live: about 1.5 s)"),
    "latest": (1, 0, "Binance's latest price (like v4)"),
}

_erfc = np.frompyfunc(math.erfc, 1, 1)


def norm_cdf(x: np.ndarray) -> np.ndarray:
    return 0.5 * _erfc(-np.asarray(x, dtype=float) / math.sqrt(2.0)).astype(float)


@dataclass
class Graded:
    month: np.ndarray  # "YYYY-MM"
    rule: np.ndarray  # "point" | "twap"
    close: np.ndarray  # bool: official final within 2 bp of the strike
    tau: np.ndarray
    p_model: np.ndarray
    p_market: np.ndarray  # NaN when no recent trade
    y: np.ndarray
    slug: np.ndarray
    markets_considered: int
    markets_graded: int
    price: str = "smoothed"


def grade(root: str | Path, series: str, asset: str, price: str = "smoothed") -> Graded:
    spot_avg_s, late_s, _ = PRICES[price]
    root = Path(root)
    markets = _load_markets(root, series)
    trades = _load_trades(root, series)
    t0, secs = load_seconds(root, asset)

    s = _trailing_mean(secs, SMOOTH_S)
    spots = _trailing_mean(secs, spot_avg_s)
    cum_s = np.concatenate(([0.0], np.cumsum(np.nan_to_num(s))))
    logs = np.log(s)
    r = np.full_like(logs, np.nan)
    r[VOL_HORIZON_S:] = logs[VOL_HORIZON_S:] - logs[:-VOL_HORIZON_S]
    cum_r2 = np.concatenate(([0.0], np.cumsum(np.nan_to_num(r * r))))

    def idx(t: np.ndarray | int) -> np.ndarray:
        return np.asarray(t) - t0

    def mean_s(lo_t: np.ndarray, hi_t: np.ndarray) -> np.ndarray:  # inclusive seconds
        return (cum_s[idx(hi_t) + 1] - cum_s[idx(lo_t)]) / (np.asarray(hi_t) - np.asarray(lo_t) + 1)

    rows: dict[str, list] = defaultdict(list)
    considered = graded = 0
    margin = VOL_WINDOW_S + VOL_HORIZON_S + TWAP_S + SMOOTH_S
    for m in markets:
        considered += 1
        start, end = m["start_s"], m["end_s"]
        if idx(start) - margin < 0 or idx(end) >= secs.size or m["condition_id"] not in trades:
            continue
        twap_rule = m["rule"] == "twap"
        anchor = mean_s(start - TWAP_S, start) if twap_rule else s[idx(start)]
        if not anchor > 0:
            continue
        scale = m["strike"] / anchor
        t = end - TAUS
        spot = spots[idx(t) - late_s] * scale
        var_rate = (cum_r2[idx(t) + 1] - cum_r2[idx(t) - VOL_WINDOW_S + 1]) / VOL_WINDOW_S / VOL_HORIZON_S
        sigma = np.sqrt(var_rate)
        p = _probability(spot, m["strike"], sigma, TAUS.astype(float), twap_rule,
                         realized=mean_s(np.full_like(t, end - TWAP_S), t) * scale)
        market = _market_price(trades[m["condition_id"]], t)

        graded += 1
        n = TAUS.size
        rows["month"] += [m["month"]] * n
        rows["rule"] += [m["rule"]] * n
        rows["close"] += [m["close"]] * n
        rows["slug"] += [m["slug"]] * n
        rows["tau"].append(TAUS.astype(float))
        rows["p_model"].append(p)
        rows["p_market"].append(market)
        rows["y"] += [m["y"]] * n
    if not graded:
        raise ValueError("no market could be graded: import markets, binance prices and trades for the same months")
    return Graded(
        month=np.array(rows["month"]), rule=np.array(rows["rule"]), close=np.array(rows["close"]),
        tau=np.concatenate(rows["tau"]), p_model=np.concatenate(rows["p_model"]),
        p_market=np.concatenate(rows["p_market"]), y=np.array(rows["y"], dtype=float),
        slug=np.array(rows["slug"]), markets_considered=considered, markets_graded=graded,
        price=price,
    )


def _probability(spot, strike, sigma, tau, twap_rule, realized):
    with np.errstate(all="ignore"):  # the unused branch of each np.where may hold invalid values
        return _probability_inner(spot, strike, sigma, tau, twap_rule, realized)


def _probability_inner(spot, strike, sigma, tau, twap_rule, realized):
    log_mean = np.log(spot)
    if not twap_rule:
        var = sigma ** 2 * tau
    else:
        inside = tau < TWAP_S
        var = np.where(inside, (tau / TWAP_S) ** 2 * sigma ** 2 * tau / 3.0,
                       sigma ** 2 * ((tau - TWAP_S) + TWAP_S / 3.0))
        elapsed = TWAP_S - tau
        log_mean = np.where(inside, (elapsed * np.log(realized) + tau * np.log(spot)) / TWAP_S, log_mean)
    dist = log_mean - math.log(strike)
    with np.errstate(divide="ignore", invalid="ignore"):
        z = dist / np.sqrt(var)
    p = norm_cdf(np.nan_to_num(z, nan=0.0, posinf=40.0, neginf=-40.0))
    return np.where(var > 0, p, (dist >= 0).astype(float))


def _market_price(trades: tuple[np.ndarray, np.ndarray], t: np.ndarray) -> np.ndarray:
    ts, up_price = trades
    i = np.searchsorted(ts, t, side="left") - 1  # last trade strictly before t
    out = np.full(t.shape, np.nan)
    ok = i >= 0
    fresh = ok & (t - ts[np.clip(i, 0, None)] <= STALE_TRADE_S)
    out[fresh] = up_price[i[fresh]]
    return out


def _trailing_mean(x: np.ndarray, k: int) -> np.ndarray:
    c = np.concatenate(([0.0], np.cumsum(x)))
    out = np.full_like(x, np.nan)
    out[k - 1:] = (c[k:] - c[:-k]) / k
    return out


def _load_markets(root: Path, series: str) -> list[dict]:
    markets = read_table(root, "markets", columns=["slug", "series", "condition_id", "up_token", "start_ns",
                                                   "end_ns", "settle_rule"]).table
    res = read_table(root, "resolutions", columns=["slug", "up_price", "price_to_beat", "final_price"]).table
    if markets is None or res is None:
        raise ValueError(f"no imported markets in {root}")
    outcome = {r["slug"]: r for r in res.to_pylist()}
    out = []
    for m in markets.to_pylist():
        r = outcome.get(m["slug"])
        if m["series"] != series or r is None:
            continue
        strike, final = r.get("price_to_beat"), r.get("final_price")
        if strike is None or final is None or math.isnan(strike) or math.isnan(final):
            continue
        start_s = m["start_ns"] // 10**9
        out.append({
            "slug": m["slug"], "condition_id": m["condition_id"], "up_token": m["up_token"],
            "start_s": start_s, "end_s": m["end_ns"] // 10**9, "rule": m["settle_rule"],
            "strike": strike, "y": r["up_price"],
            "close": abs(final - strike) / strike * 1e4 < CLOSE_CALL_BP,
            "month": datetime.fromtimestamp(start_s, timezone.utc).strftime("%Y-%m"),
        })
    return out


def _load_trades(root: Path, series: str) -> dict[str, tuple[np.ndarray, np.ndarray]]:
    """condition id -> (trade seconds, UP-equivalent price), sorted by time. DOWN trades become 1 - price."""
    files = sorted(str(p) for p in (root / "trades").rglob(f"trades-*-polymarket-{series}.parquet"))
    if not files:
        raise ValueError(f"no imported trades for {series} in {root}; run cbin import trades first")
    table = ds.dataset(files, format="parquet").to_table(columns=["asset", "ts_exch_ns", "price"])
    markets = read_table(root, "markets", columns=["condition_id", "up_token", "down_token"]).table.to_pylist()
    cids = [m["condition_id"] for m in markets]
    token_info = {}
    for i, m in enumerate(markets):
        token_info[m["up_token"]] = (i, True)
        token_info[m["down_token"]] = (i, False)

    encoded = table.column("asset").combine_chunks().dictionary_encode()
    codes = encoded.indices.to_numpy(zero_copy_only=False)
    known = [token_info.get(tok, (-1, True)) for tok in encoded.dictionary.to_pylist()]
    code_market = np.array([k[0] for k in known], dtype=np.int64)
    code_up = np.array([k[1] for k in known], dtype=bool)
    market_ix = code_market[codes]
    ts = table.column("ts_exch_ns").to_numpy() // 10**9
    price = table.column("price").to_numpy()
    up_price = np.where(code_up[codes], price, 1.0 - price)

    keep = market_ix >= 0
    market_ix, ts, up_price = market_ix[keep], ts[keep], up_price[keep]
    order = np.lexsort((ts, market_ix))
    market_ix, ts, up_price = market_ix[order], ts[order], up_price[order]
    bounds = np.flatnonzero(np.diff(market_ix)) + 1
    out = {}
    for a, b in zip(np.concatenate(([0], bounds)), np.concatenate((bounds, [market_ix.size]))):
        if b > a:
            out[cids[market_ix[a]]] = (ts[a:b], up_price[a:b])
    return out


# ------------------------------------------------------------------ report


def report(g: Graded) -> str:
    quoted = ~np.isnan(g.p_market)
    n_markets = len(set(g.slug[quoted]))
    lines = [
        f"Graded {g.markets_graded:,} of {g.markets_considered:,} markets with official prices "
        f"({int(quoted.sum()):,} moments with a trade in the previous {STALE_TRADE_S} s, {n_markets:,} markets).",
        f"Model: v3 formula; strike official; current price = {PRICES[g.price][2]}, scaled to the official strike.",
        "Market: last trade price. Outcome: official.",
    ]
    if n_markets < MIN_MARKETS:
        lines.append(f"WARNING: only {n_markets} markets; treat as noise.")
    lines.append("")
    lines.append(_table("All moments", g, quoted))
    lines.append(_table("Excluding close calls (official move under 2 bp)", g, quoted & ~g.close))
    lines.append(_table("Close calls only", g, quoted & g.close))

    lines.append("By time left (all moments):")
    lines.append(f"  {'seconds left':<14}{'moments':>9}{'model':>9}{'market':>9}{'skill':>9}")
    for lo, hi in TAU_BUCKETS:
        sel = quoted & (g.tau >= lo) & (g.tau < hi)
        lines.append(_row(f"{lo}-{hi}", g, sel))
    lines.append("")
    lines.append("By settlement rule:")
    lines.append(f"  {'rule':<14}{'moments':>9}{'model':>9}{'market':>9}{'skill':>9}")
    for rule in ("point", "twap"):
        lines.append(_row(rule, g, quoted & (g.rule == rule)))
    lines.append("")
    lines.append("By month:")
    lines.append(f"  {'month':<14}{'moments':>9}{'model':>9}{'market':>9}{'skill':>9}")
    for month in sorted(set(g.month)):
        lines.append(_row(month, g, quoted & (g.month == month)))
    lines.append("")
    lines.append("Reliability (all moments): predicted P(UP) vs how often UP won")
    lines.append(f"  {'bin':<11}{'model n':>9}{'model UP%':>11}{'market n':>10}{'market UP%':>12}")
    mb = {round(b.lo, 1): b for b in reliability(g.p_model[quoted], g.y[quoted])}
    kb = {round(b.lo, 1): b for b in reliability(g.p_market[quoted], g.y[quoted])}
    for lo in sorted(set(mb) | set(kb)):
        a, b = mb.get(lo), kb.get(lo)
        lines.append(f"  {lo:.1f}-{lo + 0.1:.1f}    {(a.n if a else 0):>9}{(a.freq if a else math.nan):>11.3f}"
                     f"{(b.n if b else 0):>10}{(b.freq if b else math.nan):>12.3f}")
    lines.append("")
    lines.append("Brier: lower is better (0.25 = always 50%). Skill = 1 - model Brier / market Brier; "
                 "positive means the model beat the market's last trade.")
    return "\n".join(lines)


def brier(p: np.ndarray, y: np.ndarray) -> float:
    return float(np.mean((p - y) ** 2)) if p.size else math.nan


def log_loss(p: np.ndarray, y: np.ndarray, eps: float = 1e-4) -> float:
    if not p.size:
        return math.nan
    p = np.clip(p, eps, 1 - eps)
    return float(-np.mean(y * np.log(p) + (1 - y) * np.log(1 - p)))


def _table(title: str, g: Graded, sel: np.ndarray) -> str:
    if not sel.any():
        return f"{title}: no moments\n"
    y = g.y[sel]
    bm, bk = brier(g.p_model[sel], y), brier(g.p_market[sel], y)
    lm, lk = log_loss(g.p_model[sel], y), log_loss(g.p_market[sel], y)
    return (f"{title}: {int(sel.sum()):,} moments, {len(set(g.slug[sel])):,} markets\n"
            f"  {'':<10}{'brier':>9}{'log loss':>10}\n"
            f"  {'model':<10}{bm:>9.4f}{lm:>10.4f}   skill vs market {1 - bm / bk:+.1%}\n"
            f"  {'market':<10}{bk:>9.4f}{lk:>10.4f}\n")


def _row(label: str, g: Graded, sel: np.ndarray) -> str:
    if not sel.any():
        return f"  {label:<14}{0:>9}"
    y = g.y[sel]
    bm, bk = brier(g.p_model[sel], y), brier(g.p_market[sel], y)
    return f"  {label:<14}{int(sel.sum()):>9,}{bm:>9.4f}{bk:>9.4f}{1 - bm / bk:>+9.1%}"
