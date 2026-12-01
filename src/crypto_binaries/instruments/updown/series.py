"""Polymarket crypto Up or Down series: names, durations and window arithmetic.

A series is an asset plus a window length, written ``btc-5m``. Each window is
its own market with a predictable event slug,
``{asset}-updown-{duration}-{window_start_unix}`` (e.g.
``btc-updown-5m-1795833300``), and the series itself has the Gamma slug
``{asset}-up-or-down-{duration}``.
"""

from __future__ import annotations

from dataclasses import dataclass

DURATION_S: dict[str, int] = {"5m": 300, "15m": 900}


@dataclass(frozen=True)
class SeriesSpec:
    asset: str  # "btc"
    duration: str  # "5m"

    @property
    def key(self) -> str:
        return f"{self.asset}-{self.duration}"

    @property
    def duration_s(self) -> int:
        return DURATION_S[self.duration]

    @property
    def gamma_slug(self) -> str:
        """The series slug on Gamma, e.g. ``btc-up-or-down-5m``."""
        return f"{self.asset}-up-or-down-{self.duration}"

    @classmethod
    def parse(cls, text: str) -> SeriesSpec:
        asset, sep, duration = text.strip().lower().partition("-")
        if not sep or not asset or duration not in DURATION_S:
            raise ValueError(
                f"bad series {text!r}; expected ASSET-DURATION with duration in {sorted(DURATION_S)}"
            )
        return cls(asset=asset, duration=duration)


def window_start(now_s: float, duration_s: int) -> int:
    t = int(now_s)
    return t - t % duration_s


def event_slug(asset: str, duration: str, start_s: int) -> str:
    return f"{asset.lower()}-updown-{duration}-{start_s}"
