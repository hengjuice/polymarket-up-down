# Extending the project

The code is split by job, so each kind of addition lands in one place:

```text
src/crypto_binaries/
├── core/           events, event bus, clock, time helpers, credentials
├── venues/         one folder per data source (live feed + history download)
│   ├── base.py         WebSocket machinery every live feed shares
│   ├── registry.py     feeds selectable by name (cbin record --feeds)
│   ├── polymarket/     order books (clob), market lists (gamma), past markets and trades
│   ├── chainlink/      PolyBolt: the settlement price
│   ├── binance/        live feed + free 1-second history
│   ├── coinbase/
│   └── hyperliquid/
├── instruments/    what is traded and how it settles
│   └── updown/         Up or Down series (btc-5m, ...), market discovery
├── marketdata/     order-book rebuilding, feed statistics
├── models/         probability formulas and the live predictor
├── strategies/     the Strategy interface, a registry, and each strategy
├── execution/      orders, fees, portfolio, fill simulator
├── engine/         things that run: recorder, replay, backtest, reprice
├── research/       calibration, proxy check, history grading
├── storage/        Parquet writer and reader
└── cli/            the cbin command, one file per group of commands
```

Dependencies point one way: `core` ← `venues`, `instruments`, `marketdata`,
`models` ← `strategies`, `execution` ← `engine`, `research` ← `cli`. Nothing in
`core` imports from the rest.

## Add a venue

1. Create `venues/<name>/feed.py` with a `WsFeed` subclass. It only describes
   the venue: its URL, its subscribe messages and a pure `parse()` that turns
   one decoded message into events (`PriceTick`, `Trade`, ...).
2. Decorate the class with `@register_feed("<name>")` and add the module to
   `BUILTIN_FEED_MODULES` in `venues/registry.py`.
3. Test `parse()` against a captured message (see `tests/test_parsers.py`).

It is then available as `cbin record --feeds <name>,...`. The constructor
takes `(bus, assets)`. If the venue needs keys, load them in `core/credentials.py`
(as `PolyBoltCredentials.from_env()` does) so a missing key stops `cbin record`
with a clear message. Historical downloads for the venue go
next to the feed, in `venues/<name>/history.py`, writing the same tables the
recorder writes so replay reads both.

## Add an instrument

An instrument family is a folder under `instruments/`. `updown/` shows the
parts: a spec that names a series (`SeriesSpec`), slug and window arithmetic
(`series.py`), and a registry that finds live markets and announces them as
`MarketMeta` events and `Resolution` events when they settle (`registry.py`).

- **Another asset or window length** of Up or Down: nothing to write. Use
  `--series eth-15m`; add the duration to `DURATION_S` if it is new.
- **A different kind of market** (a price-range market, or Kalshi): add
  `instruments/<kind>/` with its own registry. If its settlement rule differs,
  add a model for it in `models/` and keep the events it publishes the same
  shape, so replay, the simulator and strategies work unchanged.

## Add a strategy

1. Create `strategies/<name>.py`:

```python
from dataclasses import dataclass, field

from crypto_binaries.strategies.base import Context, Strategy
from crypto_binaries.strategies.registry import register_strategy


@dataclass
class MyConfig:
    threshold: float = 0.1
    stake: float = 20.0


@register_strategy
@dataclass
class MyStrategy(Strategy):
    """One line shown by `cbin strategies`."""

    name = "my-strategy"
    Config = MyConfig
    config: MyConfig = field(default_factory=MyConfig)

    def start(self, ctx: Context) -> None:
        self.ctx = ctx
        ctx.every(1.0, self.on_timer)

    def on_timer(self, now_ns: int) -> None:
        for market in self.ctx.markets.values():
            ask = self.ctx.best_ask(market.up_token)
            # self.ctx.buy(market.up_token, price=ask, size=self.config.stake / ask)
```

2. Add the module to `BUILTIN_STRATEGY_MODULES` in `strategies/registry.py`.
3. Run it: `cbin backtest data --strategy my-strategy --set threshold=0.2`.
   `cbin strategies` lists every strategy and its settings.

Use only the `Context`: the clock, books, orders and positions. That is what
lets the same code run in a backtest today and in paper trading later.

## Backtest on historical data

`cbin backtest` replays any folder in the recorder's format, so there are two
sources:

- **A recording** (`data/`): full order books, every feed. Most realistic.
- **Imported history** (`history/`, from `cbin import ...`): a year of
  markets, outcomes, official prices, Binance 1-second prices and Polymarket
  trades, but no order books. `cbin grade-history` already grades models on
  it. To backtest a strategy on it, the fill simulator needs a fill rule for
  trades instead of books (for example: fill at the next trade price at or
  better than the limit). That belongs in `execution/` as a second exchange
  with the same methods as `SimExchange`, chosen in `engine/backtest.py`.

## Paper trading on live data

Everything a strategy touches goes through `Context`, which takes a `Clock`
(`core/clock.py`). Backtests use `SimLoop`, a clock driven by the replayed
data. Paper trading needs:

1. A **live clock**: a class with the same four methods (`now_ns`, `call_at`,
   `call_later`, `every`) built on `asyncio` and wall time.
2. An **`engine/paper.py`** that wires what `engine/recorder.py` wires (feeds,
   market registry, books, the Parquet sink) plus what `engine/backtest.py`
   wires (`SimExchange`, `Portfolio`, `Context`, the strategy), using the
   live clock.
3. A `cbin paper` command in `cli/trading.py`.

The simulator then fills orders against live books. To keep a record of a
session, add order and fill events to `core/events.py` and publish them on the
bus; the Parquet sink saves every event it sees.

## Add a command

Each file in `cli/` has a `register(sub)` function that adds its commands
with `set_defaults(func=handler)`. Add a command to the file for its group, or
create a new file and list it in `COMMAND_GROUPS` in `cli/__init__.py`.
