import math
import random

import pytest

from crypto_binaries.pricing import EwmaVol, digital_up_prob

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


def test_ewma_vol_ignores_sub_interval_updates():
    vol = EwmaVol(min_dt_s=1.0)
    vol.update(0, 100.0)
    vol.update(100_000_000, 200.0)  # 0.1 s later: ignored
    assert not vol.ready
