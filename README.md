# polymarket-up-down

**Record, study and backtest Polymarket's 5- and 15-minute crypto "Up or Down" markets.**

This project listens to live market data, saves all of it to disk, measures how
well a pricing model predicts the outcomes, and replays the recordings to test
trading strategies against realistic fills and fees. Everything here is research
and paper trading: no real orders are ever sent.

> [!NOTE]
> New to prediction markets or trading jargon? Start with
> [How an Up or Down market works](#how-an-up-or-down-market-works) and keep the
> [Glossary](#glossary) open.

## Contents

1. [How an Up or Down market works](#how-an-up-or-down-market-works)
2. [The idea behind this project](#the-idea-behind-this-project)
3. [Quick start](#quick-start)
4. [The workflow](#the-workflow)
5. [Architecture](#architecture)
6. [Recording market data](#recording-market-data)
7. [Measuring the model: calibration](#measuring-the-model-calibration)
8. [Testing strategies: backtests](#testing-strategies-backtests)
9. [What we have learned so far](#what-we-have-learned-so-far)
10. [Open questions](#open-questions)
11. [Roadmap](#roadmap)
12. [Project layout](#project-layout)
13. [Glossary](#glossary)

---

## How an Up or Down market works

[Polymarket](https://polymarket.com) runs a new market every 5 minutes (and
every 15 minutes) asking one question: **will the price of Bitcoin (or ETH,
SOL, ...) be higher at the end of this window than at the start?**

Each market has two tokens, **UP** and **DOWN**. Exactly one of them pays
**$1** when the window ends; the other pays **$0**. Until then both trade
between $0 and $1, so a token's price reads as the market's probability:
UP at $0.70 means the market thinks "up" is about 70% likely.

```mermaid
flowchart LR
    A["Window opens<br/>10:00:00"] --> B["Starting price recorded<br/>(the strike)"]
    B --> C["5 minutes of trading<br/>UP and DOWN tokens<br/>change hands at $0 to $1"]
    C --> D["Window ends<br/>10:05:00"]
    D --> E{"Final price<br/>at or above<br/>the strike?"}
    E -- yes --> F["UP pays $1<br/>DOWN pays $0"]
    E -- no --> G["DOWN pays $1<br/>UP pays $0"]
```

**A worked example.** You buy 100 UP tokens at $0.40 ($40). If Bitcoin ends
the window above its starting price, they pay $100: a $60 profit before fees.
If it ends below, they pay nothing and you lose the $40.

**Which price decides?** Not an exchange. Each market's rules name a
**Chainlink** price feed (an "oracle" that averages prices from many
exchanges). Since late November 2026, newly listed markets settle on a
**time-weighted average (TWAP)** of that Chainlink price over the final
seconds of the window, compared with the price at the start.

## The idea behind this project

If you can estimate the true chance of "up" better than the market does, you
can buy whichever token is priced too cheaply. The chance depends on four
things:

| Input | Meaning | Where it comes from |
|---|---|---|
| Current price | Where Chainlink is right now | Chainlink feed |
| Strike | Where Chainlink was when the window opened | Chainlink feed, captured at the start |
| Volatility | How much the price typically moves per second | Estimated from recent Chainlink prices |
| Time left | Seconds until the window ends | The clock |

Put together with the standard formula for a yes/no ("digital") option:

```text
P(UP) = Phi( ln(current / strike) / (volatility * sqrt(time left)) )
```

`Phi` turns "how many typical moves above the strike are we?" into a
probability. Far above the strike with little time left means close to 100%;
right at the strike means 50%. The code also handles TWAP settlement, which
makes the outcome a little more predictable near the end.

The edge, if there is one, comes from estimating these inputs **better and
faster** than other traders. Chainlink updates about once a second and runs
roughly 1.4 seconds behind the big exchanges, so faster exchange feeds hint at
where it is heading.

## Quick start

You need [uv](https://docs.astral.sh/uv/) (it installs the right Python for you).

```powershell
# 1. Install dependencies and run the tests
uv sync
uv run pytest

# 2. Record live data (press Ctrl-C to stop; leave it running for hours to get useful data)
uv run cbin record --series btc-5m,eth-5m,sol-5m,btc-15m --feeds chainlink,coinbase,hyperliquid --out data

# 3. In another terminal: see what has been recorded
uv run cbin inspect data

# 4. Score the pricing model against real outcomes
uv run cbin calibrate data

# 5. Replay the recording through a strategy with realistic fills
uv run cbin backtest data --series btc-5m --latency-ms 0,150,500
```

> [!TIP]
> Recordings only become meaningful after **50+ resolved markets**, about
> 4 hours per series for the 5-minute markets. Both reports warn you when
> there are fewer.

## The workflow

```mermaid
flowchart LR
    R["Record<br/>cbin record"] --> D[("Parquet files<br/>in data/")]
    D --> I["Inspect<br/>cbin inspect"]
    D --> C["Calibrate<br/>cbin calibrate<br/>Is the model right?"]
    D --> B["Backtest<br/>cbin backtest<br/>Would it make money?"]
    C -- "improve the model" --> M["Pricing models<br/>fairvalue.py"]
    B -- "improve the strategy" --> S["Strategies<br/>strategies/"]
    M --> R
    S --> B
    B -. "next: roadmap step 3" .-> P["Paper trade live"]
```

1. **Record** everything for hours or days. The recorder also logs the
   model's prediction for each market every 5 seconds.
2. **Calibrate**: compare those predictions with what actually happened, and
   with the market's own prices. A model that cannot beat the market's prices
   is not worth trading.
3. **Backtest**: replay the recording through a strategy. The fill simulator
   decides what each order would really have been filled at, after delays,
   queues and fees.
4. Improve the model or the strategy, and repeat.

## Architecture

Everything is built around one idea: **every piece of market data becomes a
small, typed event on an in-process event bus**. Feeds publish events;
everything else subscribes. Live and replayed data look identical to the code
that consumes them, so a strategy runs unchanged in a backtest and, later, live.

```mermaid
flowchart TB
    subgraph SRC["External data sources"]
        CL["Chainlink<br/>settlement price"]
        PM["Polymarket order books<br/>and trades"]
        EX["Exchanges<br/>Binance, Coinbase, Hyperliquid"]
        GA["Gamma API<br/>market details and outcomes"]
    end

    subgraph IN["Ingest"]
        WF["WebSocket feeds<br/>parse, timestamp, reconnect"]
        MR["Market registry<br/>finds markets, opens one book<br/>connection per market"]
    end

    BUS(("Event bus"))

    subgraph OUT["Subscribers"]
        SINK["Parquet recorder"]
        BOOK["Order-book store"]
        STATS["Feed stats<br/>rates and delays"]
        PRED["Fair-value predictor"]
    end

    CL --> WF
    PM --> WF
    EX --> WF
    GA --> MR
    MR --> WF
    WF --> BUS
    MR --> BUS
    BUS --> SINK
    BUS --> BOOK
    BUS --> STATS
    BUS --> PRED
    SINK --> DISK[("data/")]
```

In a backtest, the replay engine takes the place of the live sources, and the
fill simulator takes the place of the exchange:

```mermaid
flowchart LR
    DISK[("data/")] --> RE["Replay engine<br/>events in arrival order<br/>on a simulated clock"]
    RE --> BUS(("Event bus"))
    BUS --> BOOK["Order-book store"]
    BUS --> STRAT["Strategy"]
    STRAT -- "orders" --> DELAY["Order delay<br/>e.g. 150 ms"]
    DELAY --> FILL["Fill simulator<br/>taker and maker fills, fees"]
    BOOK --> FILL
    FILL -- "fills" --> PF["Portfolio<br/>cash, positions,<br/>settlement"]
    PF --> REP["Backtest report"]
```

| Component | File(s) | What it does |
|---|---|---|
| Events | `events.py` | The typed messages everything exchanges: prices, trades, order-book updates, market details, outcomes, predictions |
| Event bus | `bus.py` | Hands each event to every subscriber immediately |
| Feeds | `feeds/` | One file per data source. Reconnect on failure; never silently swap to another source |
| Market registry | `markets/` | Finds the current and next market for each series, tracks outcomes |
| Order-book store | `book.py` | Rebuilds each token's full order book and cross-checks it against the venue |
| Recorder | `record/writer.py` | Saves every event to compressed Parquet files, one new file every 5 minutes |
| Reader | `record/reader.py` | Reads recordings back, even across format changes |
| Pricing | `pricing.py` | The probability formula and the volatility estimate |
| Predictor | `fairvalue.py` | Prices every running market with each model, every 5 seconds |
| Calibration | `calibration.py` | Scores predictions against outcomes and against the market |
| Replay engine | `replay.py` | Plays a recording back in arrival order on a simulated clock |
| Fill simulator | `sim/` | Order delay, order-book matching, maker queues, fees, portfolio |
| Strategy interface | `strategy.py` | What every strategy is written against |
| Strategies | `strategies/` | `fair-value-taker`, the reference strategy |
| Backtest | `backtest.py` | Wires replay, strategy and simulator together; builds the report |
| Command line | `cli.py` | The `cbin` command |

## Recording market data

```powershell
uv run cbin record --series btc-5m,btc-15m,eth-5m --out data
```

| Option | Default | Meaning |
|---|---|---|
| `--series` | `btc-5m` | Markets to follow, as `asset-duration` (`btc`, `eth`, `sol`, `xrp`; `5m` or `15m`) |
| `--feeds` | all four | Price feeds: `chainlink`, `binance`, `coinbase`, `hyperliquid`. Polymarket books are always recorded |
| `--out` | `data` | Folder to write to |
| `--duration` | until Ctrl-C | Seconds to run |
| `--predict-every` | `5` | Seconds between model predictions (`0` turns them off) |

### The feeds

| Feed | What it gives | Typical rate | Why it matters |
|---|---|---|---|
| Chainlink | The settlement price, about once a second | ~1/s per asset | Decides every market |
| Polymarket | Full order book and every trade for each token | ~1,500 rows/s | Where trading happens |
| Binance perpetual futures | Best bid/ask and trades | ~450 rows/s | Usually moves first; the heaviest feed |
| Coinbase spot | Price and trades in USD | ~8/s | Likely part of Chainlink's average |
| Hyperliquid perpetual futures | Best bid/ask and trades | ~10/s | A lighter second futures venue |

The model only uses Chainlink and the Polymarket book today. The exchange
feeds are recorded so strategies can learn to anticipate Chainlink.

### What lands on disk

Files are written to `data/<table>/date=YYYY-MM-DD/<table>-<time>.parquet`.
Parquet is a compressed table format; open it with pandas, polars, DuckDB or
`cbin inspect`.

| Table | One row per |
|---|---|
| `prices` | Price update from any feed |
| `trades` | Trade on any venue |
| `book` | Order-book change on Polymarket (a full snapshot is a `clear` row followed by one `level` row per price) |
| `markets` | Market discovered, with its window, fees and settlement rule |
| `resolutions` | Market outcome (UP or DOWN), usually 2 to 6 minutes after the window ends |
| `predictions` | Model prediction for one market at one moment |
| `feed_status` | Feed connect, disconnect or stall |
| `raw` | Venue message type not parsed yet, kept as-is |

## Measuring the model: calibration

A forecast is **calibrated** if things it calls 70% likely happen about 70% of
the time. `cbin calibrate` checks this using every prediction logged while
recording.

```powershell
uv run cbin calibrate data
```

```mermaid
flowchart LR
    P["predictions<br/>model P(UP) every 5 s"] --> J{"Join on<br/>market"}
    R["resolutions<br/>actual outcome"] --> J
    J --> S["Score each forecaster<br/>on the same moments"]
    S --> O["Brier score, log loss,<br/>skill vs market,<br/>by time left,<br/>reliability table"]
```

How to read it:

- **Brier score**: the average squared error of the probabilities. Lower is
  better; always guessing 50% scores 0.25.
- **Skill vs market**: how much better (positive) or worse (negative) than
  using the market's own price as the forecast. **This is the number that
  matters**: if it is negative, the model knows less than the market.
- **Reliability table**: predictions grouped into buckets (0 to 10%, 10 to 20%,
  ...) next to how often UP actually won in each bucket.

Two models run side by side so they can be compared on identical moments:

| Model | Volatility estimate |
|---|---|
| `lognormal-v1` | Built from 1-second Chainlink price changes. Too confident, because Chainlink's price is smoothed |
| `lognormal-v2` | Built from 30-second price changes, which captures the smoothing |

## Testing strategies: backtests

```powershell
uv run cbin backtest data --series btc-5m --latency-ms 0,150,500
```

A backtest replays a recording through a strategy and a **fill simulator**
that decides what each order would really have been filled at. Most backtests
look better than reality because they assume perfect fills, so this simulator
deliberately models the frictions:

```mermaid
sequenceDiagram
    participant S as Strategy
    participant D as Order delay
    participant X as Fill simulator
    participant B as Recorded order book
    participant P as Portfolio
    S->>D: buy 100 UP at up to $0.42
    Note over D: 150 ms pass.<br/>The market keeps moving.
    D->>X: order arrives
    X->>B: what is for sale at or below $0.42 now?
    B-->>X: 60 at $0.41, 40 at $0.42
    X->>P: two fills, average $0.414, plus fees
    Note over P: Shares held until the market ends,<br/>then paid $1 or $0 each
```

| Friction | How it is simulated |
|---|---|
| **Order delay** | An order decided at time T reaches the exchange at T + delay, and is matched against the book as it was then. Set with `--latency-ms`; give several values to see how fast the edge fades |
| **Taker orders** (buy or sell now) | Walk through the order book level by level, so large orders get worse average prices. Liquidity you took stays used until the venue updates that price |
| **Maker orders** (wait in the book) | Wait behind everyone already at that price and fill only once they have traded. `--queue conservative` assumes cancellations happened behind you; `optimistic` assumes ahead of you. Run both to bracket the truth |
| **Fees** | Takers pay `shares × rate × (p × (1 − p))^exponent` using each market's published rate (0.05 for BTC, 0.01 for ETH). Makers pay nothing. `--no-fees` turns fees off |
| **Settlement** | Shares still held at the end pay $1 or $0 from the recorded outcome |

### Reading the report

Example from the first two BTC 5-minute recording sessions (13 markets traded,
10 resolved). That is far too few to judge the strategy, but it shows the delay
effect clearly:

```text
  delay ms queue        orders filled  fill % events  win %     P&L $   fees $  max DD $    mk 5s c   mk 30s c
         0 conservative     13     13     85%     10    60%    107.49    15.90    139.08      -1.54      +1.50
       150 conservative     13     12     89%      9    56%     35.37    16.62    142.73      -1.88      -0.04
       500 conservative     13     12     92%      9    56%     20.49    17.13    146.84      -1.71      +0.89
```

| Column | Meaning |
|---|---|
| `fill %` | Shares filled out of shares ordered |
| `events`, `win %` | Markets traded that have resolved, and the share that made money |
| `P&L $` | Ending value minus starting cash (open positions valued at what they could be sold for) |
| `fees $` | Total fees paid |
| `max DD $` | Largest drop from a high point in account value along the way (max drawdown) |
| `mk 5s c` | **Markout**: on average, how many cents per share the price moved for (+) or against (−) each fill 5 seconds later. Persistently negative means other traders knew something first |

The same trades earned $107 with an instant order, $35 with a 150 ms delay and
$20 with 500 ms: **speed matters**, which is why it is on the roadmap.

### Writing a strategy

Strategies subclass `Strategy` and use only the `Context` they are given:

```python
from crypto_binaries.strategy import Context, Strategy


class MyStrategy(Strategy):
    name = "my-strategy"

    def start(self, ctx: Context) -> None:
        self.ctx = ctx
        ctx.every(1.0, self.on_timer)  # called every simulated second

    def on_timer(self, now_ns: int) -> None:
        for slug, market in self.ctx.markets.items():
            ask = self.ctx.best_ask(market.up_token)
            # decide, then for example:
            # self.ctx.buy(market.up_token, price=ask, size=10)
```

The reference strategy, `fair-value-taker`, buys whichever side the model
says is underpriced by at least `--min-edge` dollars per share after fees,
spends `--stake` dollars on it, and holds until the market ends.

## What we have learned so far

| Finding | Evidence |
|---|---|
| Markets settle on Chainlink, not on any exchange | Every market's rules text and `resolutionSource` |
| New markets settle on a 60-second Chainlink **TWAP** at the end | Rules text of markets listed from 2026-11-28; the TWAP rule reproduced all 8 outcomes checked on 2026-11-30, the point-price rule missed one |
| Chainlink's price is **smoothed** | Price changes over 5 to 30 s are 1.6 to 2.1 times more variable than 1-second changes suggest (Coinbase: about 1×). This is why `lognormal-v2` exists |
| Chainlink arrives about **1.4 s after Binance**; Polymarket about 0.15 s after | Feed timing measured during recording |
| v2 improved on v1 but still trailed the market | First 18-minute recording, 8 events (too few to conclude) |
| Fees differ by asset | BTC rate 0.05, ETH 0.01 (Gamma fee schedule) |
| Outcomes publish 2 to 6 minutes after a window ends | Recorded resolutions |
| Market slugs are predictable | `{asset}-updown-{5m or 15m}-{window start in Unix seconds}`, listed before the window opens |

## Open questions

1. **Exactly how is the TWAP defined?** The early data says "60-second TWAP at
   the end versus the price at the start", but needs many more markets.
2. **The exact fee formula.** The simulator uses the curve above; confirm it
   against real fills before trusting absolute profit numbers.
3. **Is v2's volatility still too low?** Both models scored better under the
   point-price rule than the TWAP rule, which hints they still underestimate
   movement. Needs 50+ markets to tell.
4. **Clock accuracy.** Timing figures include this computer's clock error;
   keep Windows Time (or NTP) running.

## Roadmap

- [x] **Recorder**: all feeds to disk, with integrity checks
- [x] **Calibration log**: score models against outcomes and the market
- [x] **Replay engine and fill simulator**: order delay, taker and maker fills, fees
- [ ] **Fair-value strategy on BTC 5m**: use the faster exchange feeds to anticipate Chainlink; paper trade on replay, then live
- [ ] **More instruments**: ETH, SOL, XRP and 15-minute markets; checks that UP + DOWN and nested windows price consistently; Kalshi's hourly BTC markets
- [ ] **More strategies** as plugins behind one risk and position-sizing layer
- [ ] **Speed**: measure first, then host near the exchange, then rewrite hot paths in a faster language if needed

## Project layout

```text
src/crypto_binaries/
├── events.py           typed events shared by everything
├── bus.py              in-process event bus
├── feeds/              one file per data source
├── markets/            market discovery and outcomes (Gamma API)
├── book.py             order-book rebuilding
├── record/             writing and reading Parquet recordings
├── stats.py            feed rates and delays
├── pricing.py          probability formula and volatility estimates
├── fairvalue.py        live predictor and model definitions
├── calibration.py      prediction scoring
├── replay.py           replay engine and simulated clock
├── sim/                fill simulator: orders, fees, exchange, portfolio
├── strategy.py         strategy interface
├── strategies/         strategies (fair-value-taker)
├── backtest.py         backtest runner and report
└── cli.py              the cbin command
tests/                  unit and end-to-end tests (uv run pytest)
```

## Glossary

| Term | Meaning |
|---|---|
| **Ask / bid** | The lowest price someone will sell at / the highest price someone will buy at |
| **Backtest** | Running a strategy on recorded data to see how it would have done |
| **Calibration** | Whether predicted probabilities match how often things actually happen |
| **Chainlink** | A price oracle: a service that publishes a reference price built from many exchanges. These markets settle on it |
| **Digital option** | A bet that pays a fixed amount if a condition is true at expiry, nothing otherwise. Each UP or DOWN token is one |
| **Drawdown** | A fall in account value from a previous high |
| **Edge** | How much a model thinks a token is worth above its price, per share, after fees |
| **Fill** | A completed trade of (part of) an order |
| **Maker / taker** | A maker order waits in the order book for someone to trade with it; a taker order trades immediately with orders already there. Takers pay fees here |
| **Markout** | How the price moved after a fill; tells you whether you traded with better-informed people |
| **Order book** | The list of all waiting buy and sell orders at each price |
| **Perpetual future ("perp")** | A futures contract with no expiry, traded heavily on crypto exchanges; often moves before spot prices |
| **Queue position** | How many shares wait ahead of your order at the same price; they trade first |
| **Strike** | The starting price each market compares against |
| **TWAP** | Time-weighted average price: the average over a window, which smooths out last-second spikes |
| **Volatility** | How much a price typically moves; here measured per second |

---

*Research and paper-trading software. It does not place real orders and is not
financial advice. Check that you are allowed to use Polymarket where you live
before trading real money.*
