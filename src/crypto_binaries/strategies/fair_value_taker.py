"""Reference strategy: buy whichever side the fair-value model says is cheap, hold to the end.

It exists to exercise the replay engine and fill simulator end to end, and as
a baseline for the real strategy work (roadmap step 3). Rules:

- Every ``check_every_s``, price each running event with one fair-value model
  (``lognormal-v4`` by default), using the settlement rule stated in the
  event's text.
- For each side, edge = model probability - best ask - taker fee per share.
- If the better side's edge is at least ``min_edge``, send one taker order for
  ``stake`` dollars at the current best ask, and never trade that event again.
- Hold the shares until the event resolves.

The default model needs Chainlink and at least one exchange feed in the data;
without an exchange feed it makes no trades (use ``--set model=lognormal-v3``).
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field

from crypto_binaries.models.fairvalue import MODELS, FairValuePredictor
from crypto_binaries.strategies.base import Context, Strategy
from crypto_binaries.strategies.registry import register_strategy


@dataclass
class FairValueTakerConfig:
    model: str = "lognormal-v4"  # needs an exchange feed; lognormal-v3 needs only Chainlink
    min_edge: float = 0.03  # dollars per share, after fees
    stake: float = 50.0  # dollars per event
    min_tau_s: float = 10.0  # do not trade in the last seconds of a window
    check_every_s: float = 1.0


@dataclass
class Decision:
    ts_ns: int
    slug: str
    outcome: str  # "UP" | "DOWN"
    tau_s: float
    model_p: float
    ask: float
    fee_per_share: float
    edge: float
    order_id: int


@register_strategy
@dataclass
class FairValueTaker(Strategy):
    """Buy whichever side the model says is cheap by at least min_edge; hold to the end."""

    config: FairValueTakerConfig = field(default_factory=FairValueTakerConfig)
    decisions: list[Decision] = field(default_factory=list)

    name = "fair-value-taker"
    Config = FairValueTakerConfig

    def start(self, ctx: Context) -> None:
        spec = next((m for m in MODELS if m.id == self.config.model), None)
        if spec is None:
            raise ValueError(f"unknown model {self.config.model!r}; choose from {[m.id for m in MODELS]}")
        self.ctx = ctx
        self.predictor = FairValuePredictor(ctx.bus, ctx.books, models=(spec,))
        self.traded: set[str] = set()
        ctx.every(self.config.check_every_s, self.on_timer)

    def on_timer(self, now_ns: int) -> None:
        cfg = self.config
        for pred in self.predictor.predict(now_ns):
            if pred.slug in self.traded or pred.tau_s < cfg.min_tau_s:
                continue
            meta = self.ctx.markets.get(pred.slug)
            if meta is None:
                continue
            p_up = pred.p_twap if pred.settle_rule == "twap" else pred.p_point
            best = None
            for outcome, token, prob in (("UP", meta.up_token, p_up), ("DOWN", meta.down_token, 1.0 - p_up)):
                ask = self.ctx.best_ask(token)
                if math.isnan(ask) or not 0.0 < ask < 1.0:
                    continue
                fee = self.ctx.exchange.fees.taker_fee(1.0, ask, meta)
                edge = prob - ask - fee
                if best is None or edge > best[0]:
                    best = (edge, outcome, token, prob, ask, fee)
            if best is None or best[0] < cfg.min_edge:
                continue
            edge, outcome, token, prob, ask, fee = best
            shares = cfg.stake / ask
            if not math.isnan(meta.min_size) and shares < meta.min_size:
                continue
            order = self.ctx.buy(token, price=ask, size=shares, tag=f"{outcome} edge={edge:.3f}")
            if order is None:
                continue  # not enough cash right now
            self.traded.add(pred.slug)
            self.decisions.append(
                Decision(now_ns, pred.slug, outcome, pred.tau_s, prob, ask, fee, edge, order.id)
            )
