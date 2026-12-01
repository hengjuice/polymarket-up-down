import math
import random

import pytest

from crypto_binaries.models.pricing import EwmaVol, digital_up_prob

SIGMA = 0.0003  # per sqrt-second, roughly 53% annualized


def test_at_the_money_is_half():
    assert digital_up_prob(100.0, 100.0, SIGMA, 120) == pytest.approx(0.5)


def test_monotonic_in_spot_and_converges_at_expiry():
    lo = digital_up_prob(99.9, 100.0, SIGMA, 120)
    hi = digital_up_prob(100.1, 100.0, SIGMA, 120)
    assert lo < 0.5 < hi
    assert digital_up_prob(100.1, 100.0, SIGMA, 0) == 1.0
    assert digital_up_prob(99.9, 100.0, SIGMA, 0) == 0.0
    # Equal at expiry counts as UP (rules: ">= the price at the beginning").
    assert digital_up_prob(100.0, 100.0, SIGMA, 0) == 1.0


def test_twap_reduces_variance_so_in_the_money_is_more_certain():
    point = digital_up_prob(100.05, 100.0, SIGMA, 90)
    twap = digital_up_prob(100.05, 100.0, SIGMA, 90, twap_s=60)
    assert twap > point > 0.5


def test_inside_twap_window_uses_realized_average():
    with pytest.raises(ValueError):
        digital_up_prob(100.0, 100.0, SIGMA, 30, twap_s=60)
    # Spot just dipped below the strike, but the first half of the TWAP window
    # averaged well above it. A point-price model says DOWN is favoured; the
    # TWAP model knows half the average is already locked in above the strike.
    point = digital_up_prob(99.99, 100.0, SIGMA, 30)
    twap = digital_up_prob(99.99, 100.0, SIGMA, 30, twap_s=60, realized_avg=100.2)
    assert point < 0.5
    # log-mean ~ ln(100.095), sd = 0.5 * SIGMA * sqrt(10) -> z ~ 2.0
    assert twap == pytest.approx(0.977, abs=0.002)


def test_ewma_vol_recovers_known_sigma():
    rng = random.Random(7)
    vol = EwmaVol(halflife_s=3600)
    price, ts = 60_000.0, 0
    for _ in range(20_000):
        ts += 1_000_000_000
        price *= math.exp(SIGMA * rng.gauss(0.0, 1.0))
        vol.update(ts, price)
    assert vol.ready
    assert vol.sigma == pytest.approx(SIGMA, rel=0.1)


def test_horizon_returns_recover_vol_of_a_smoothed_series():
    """Chainlink-like smoothing: observe a 5 s moving average of a random walk.

    1 s returns of the smoothed series understate sigma (~sqrt(1/5) of it);
    overlapping 30 s returns recover it.
    """
    rng = random.Random(11)
    one_second = EwmaVol(halflife_s=7200)
    horizon = EwmaVol(halflife_s=7200, horizon_s=30)
    log_price, window, ts = math.log(60_000.0), [], 0
    for _ in range(40_000):
        ts += 1_000_000_000
        log_price += SIGMA * rng.gauss(0.0, 1.0)
        window = (window + [log_price])[-5:]
        observed = math.exp(sum(window) / len(window))
        one_second.update(ts, observed)
        horizon.update(ts, observed)
    assert one_second.sigma < 0.6 * SIGMA
    assert horizon.sigma == pytest.approx(SIGMA, rel=0.15)


def test_horizon_vol_needs_a_full_horizon_of_history():
    vol = EwmaVol(horizon_s=30)
    for t in range(30):
        vol.update(t * 1_000_000_000, 100.0 + t)
    assert not vol.ready  # newest sample is 29 s after the oldest
    vol.update(30 * 1_000_000_000, 130.0)
    assert vol.ready and vol.samples == 1


def test_ewma_vol_ignores_sub_interval_updates():
    vol = EwmaVol(min_dt_s=1.0)
    vol.update(0, 100.0)
    vol.update(100_000_000, 200.0)  # 0.1 s later: ignored
    assert not vol.ready
