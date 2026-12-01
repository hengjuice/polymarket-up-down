"""Fair value of an up/down binary.

An up/down event pays $1 on UP if the settlement price at the end of the window
is >= the strike (the price at the start). Under a driftless lognormal model
over a few minutes:

    P(UP) = Phi( ln(S / K) / (sigma * sqrt(tau)) )

with ``sigma`` in log-return units per sqrt-second and ``tau`` in seconds.

TWAP settlement: markets listed from 2026-11-28 resolve on a Chainlink
"TWAP 60s" stream rather than a point price (see ``markets/gamma.py``). If the
settlement price is a TWAP over the final ``L`` seconds, the averaging removes
variance. With ``tau >= L``, the log-TWAP variance is
``sigma^2 * (tau - L) + sigma^2 * L / 3``. With ``tau < L``, part of the average
is already fixed (``realized_avg`` over the elapsed ``L - tau`` seconds). Pass
``twap_s`` to use that model, and check it against recorded resolutions
before trusting it.
"""

from __future__ import annotations

import math
from collections import deque


def norm_cdf(x: float) -> float:
    return 0.5 * math.erfc(-x / math.sqrt(2.0))


def digital_up_prob(
    spot: float,
    strike: float,
    sigma: float,
    tau_s: float,
    *,
    twap_s: float = 0.0,
    realized_avg: float | None = None,
) -> float:
    """Probability the event settles UP.

    spot: current estimate of the settlement-source price.
    strike: the settlement-source price at the start of the window.
    sigma: volatility of log price per sqrt-second (``EwmaVol.sigma``).
    tau_s: seconds until the end of the window.
    twap_s: settlement averaging window in seconds (0 = point price).
    realized_avg: average price so far inside the TWAP window, needed when
        ``tau_s < twap_s``.
    """
    if spot <= 0.0 or strike <= 0.0:
        raise ValueError("spot and strike must be positive")
    log_mean = math.log(spot)
    if twap_s <= 0.0:
        var = sigma * sigma * max(tau_s, 0.0)
    elif tau_s >= twap_s:
        var = sigma * sigma * ((tau_s - twap_s) + twap_s / 3.0)
    else:
        if realized_avg is None or realized_avg <= 0.0:
            raise ValueError("realized_avg is required inside the TWAP window")
        tau = max(tau_s, 0.0)
        elapsed = twap_s - tau
        log_mean = (elapsed * math.log(realized_avg) + tau * math.log(spot)) / twap_s
        var = (tau / twap_s) ** 2 * sigma * sigma * tau / 3.0
    distance = log_mean - math.log(strike)
    if var <= 0.0:
        return 1.0 if distance >= 0.0 else 0.0
    return norm_cdf(distance / math.sqrt(var))


class EwmaVol:
    """Exponentially weighted realized volatility from irregular price updates.

    Samples at most once per ``min_dt_s``. Each sample contributes
    ``r^2 / dt``, a variance rate per second, so feed bursts and gaps do not
    distort the estimate. ``sigma`` is per sqrt-second; multiply by
    ``sqrt(31_536_000)`` for an annualized figure.

    ``horizon_s`` sets the return horizon. With 0 (the default) each sample
    uses the return since the previous sample. With e.g. 30, each sample uses
    the overlapping return over the last ~30 s. That matters for smoothed
    series such as the Chainlink stream, whose 1 s returns are positively
    autocorrelated: per-second variance then understates the variance over a
    pricing horizon, and a longer return horizon captures it (measured
    variance ratio ~1.6-2.1 at 5-30 s on 2026-11-30).
    """

    def __init__(self, halflife_s: float = 300.0, min_dt_s: float = 1.0, horizon_s: float = 0.0) -> None:
        self.halflife_s = halflife_s
        self.min_dt_s = min_dt_s
        self.horizon_s = horizon_s
        self._last_ts_ns: int | None = None
        self._last_price = 0.0
        self._var: float | None = None
        self._history: deque[tuple[int, float]] = deque()
        self.samples = 0  # number of returns folded into the estimate

    def update(self, ts_ns: int, price: float) -> None:
        if price <= 0.0:
            return
        if self._last_ts_ns is not None and (ts_ns - self._last_ts_ns) / 1e9 < self.min_dt_s:
            return
        base = self._base(ts_ns)
        step_s = (ts_ns - self._last_ts_ns) / 1e9 if self._last_ts_ns is not None else 0.0
        self._last_ts_ns, self._last_price = ts_ns, price
        if self.horizon_s > 0.0:
            self._history.append((ts_ns, price))
        if base is None:
            return
        base_ts, base_price = base
        dt = (ts_ns - base_ts) / 1e9
        r = math.log(price / base_price)
        rate = r * r / dt
        if self._var is None:
            self._var = rate
        else:
            decay = 0.5 ** (step_s / self.halflife_s)
            self._var = decay * self._var + (1.0 - decay) * rate
        self.samples += 1

    def _base(self, ts_ns: int) -> tuple[int, float] | None:
        """The price the next return is measured from, or None if there is none yet."""
        if self.horizon_s <= 0.0:
            if self._last_ts_ns is None:
                return None
            return self._last_ts_ns, self._last_price
        boundary = ts_ns - int(self.horizon_s * 1e9)
        history = self._history
        while len(history) >= 2 and history[1][0] <= boundary:
            history.popleft()
        if history and history[0][0] <= boundary:
            return history[0]
        return None

    @property
    def ready(self) -> bool:
        return self._var is not None

    @property
    def sigma(self) -> float:
        return math.sqrt(self._var) if self._var is not None else math.nan
