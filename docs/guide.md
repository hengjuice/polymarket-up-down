# Guide

Reference details behind the [README](../README.md).

- [Feeds](#feeds)
- [Files in data/](#files-in-data)
- [Historical data](#historical-data)
- [Reading the calibration report](#reading-the-calibration-report)
- [Reading the backtest report](#reading-the-backtest-report)
- [Paper trading](#paper-trading)
- [Writing a strategy](#writing-a-strategy)
- [Findings so far](#findings-so-far)
- [Code layout](#code-layout)
- [Glossary](#glossary)

## Feeds

| Feed | Gives | Rate | Why |
|---|---|---|---|
| `chainlink` | The Chainlink price and Chainlink's own 60-second average (`chainlink-twap` in `data/`), via Polymarket's PolyBolt feed; needs credentials | ~1/s each, per asset | Decides every market |
| Polymarket (always on) | Full order book and trades per token | ~1,500 rows/s | Where trading happens |
| `binance` | Perpetual futures best bid/ask and trades | ~450 rows/s | Usually moves first; the heaviest feed |
| `coinbase` | Spot price and trades | ~8/s | Likely part of Chainlink's average |
| `hyperliquid` | Perpetual futures best bid/ask and trades | ~10/s | A lighter second futures venue |

Model v4 uses the exchange feeds to estimate where Chainlink is now, because
Chainlink's own price arrives about 1.5 s late. It works with any one of them
and gives more weight to whichever has tracked Chainlink best in the last
minute or so. With no exchange feed, or no Chainlink, it makes no prediction.

If the recorder logs `chainlink_not_entitled`, the Chainlink key in `.env` no
longer has access to the price streams. Everything else is still recorded, but
no model can price markets until the key works again.

If it warns that this computer's clock looks fast or slow, turn on Windows'
time sync (Settings > Time & language > Date & time > Set time automatically).
Every live model and paper order depends on knowing how many seconds are left.

## Files in data/

`data/<table>/date=YYYY-MM-DD/<table>-<time>.parquet`, one new file per table
every 5 minutes. Open them with pandas, polars or DuckDB.

| Table | One row per |
|---|---|
| `prices` | Price update from any feed |
| `trades` | Trade on any venue |
| `book` | Polymarket order-book change (a snapshot is a `clear` row followed by `level` rows) |
| `markets` | Market discovered: window, fees, settlement rule |
| `resolutions` | Outcome, usually 2 to 6 minutes after the window ends, with the official strike and final price when Polymarket publishes them |
| `predictions` | Model prediction for one market at one moment |
| `orders`, `fills` | Paper trading only: each finished order, and each simulated fill |
| `feed_status` | Feed connect, disconnect or stall |
| `raw` | Venue message not parsed yet, kept as-is |

## Historical data

Live recordings start when the recorder starts. For longer history, importers
fill a separate folder (`history/`) in the same format, so the other commands
work on it too.

```powershell
uv run cbin import markets --series btc-5m,eth-5m --since 2025-12-01
uv run cbin inspect history
```

`import markets` fetches every closed market from Polymarket's Gamma API (the
series start on 2025-12-18), with its outcome and, for most markets, the
official strike and final price. It works month by month: finished months
already on disk are skipped, so rerunning it only fetches what is new. Gaps in
coverage are real: Polymarket occasionally runs no markets for a few hours.

Chainlink's own price history is not free, so Binance's 1-second prices stand
in for it:

```powershell
uv run cbin import binance --symbols BTCUSDT --since 2026-02-01
uv run cbin proxy-check history --series btc-5m
```

`import binance` downloads Binance's public archive (data.binance.vision),
checking every file against Binance's published checksum. `proxy-check`
rebuilds each market's strike and final price from Binance, following that
market's rule, and compares them with the official values. It tries Binance's
plain close and averages over the last few seconds, each shifted by up to 2
seconds, and reports how often each one gets the outcome right.

To grade the model over the imported year, add Polymarket's trades (the
market's own price at each moment) and run the grader:

```powershell
uv run cbin import trades --series btc-5m --since 2026-02-01 --every 16
uv run cbin grade-history history --series btc-5m
```

`import trades` fetches every trade of each imported market from Polymarket's
Data API. A 5-minute market has 1,000–4,000 trades and the API serves about
1.5 markets a second, so `--every 16` (1 market in 16, about 4,400 markets for
Feb–Nov) keeps it under an hour and is plenty for grading. `grade-history` prices every graded market every 10 s from 290 s to
10 s before the end with v3's formula, using the official strike and Binance's
5 s average scaled to match that strike at the window start. It compares the
model with the last trade price (ignored if older than 30 s) against the
official outcome, overall, by time left, by settlement rule and by month.
`--price late` gives the model a price 2 s old, a little worse than what v3
sees live (about 1.5 s), and
`--price latest` the newest one, as v4 aims for.
Close calls (official move under 2 bp) are shown separately, because the
Binance stand-in decides about 1 in 10 of them the wrong way.

Order books cannot be imported (nobody publishes them after the fact), so
trading backtests on imported history can only be approximate.

## Reading the calibration report

`cbin calibrate` joins every logged prediction with the market's outcome.

- **Brier score**: average squared error of the probabilities. Lower is better;
  always guessing 50% scores 0.25.
- **Skill vs market**: better (+) or worse (−) than using the market's own
  price as the forecast. The number that matters.
- **By time to expiry**: where in the window the model wins or loses.
- **Reliability table**: predictions grouped by probability, next to how often
  UP actually won.

Rows within one market share a single outcome, so judge it by the number of
markets (it warns below 50), not rows.

| Model | Volatility estimate | Strike | Current price |
|---|---|---|---|
| `lognormal-v1` | From 1-second Chainlink moves | Price at the start | Last Chainlink tick |
| `lognormal-v2` | From 30-second moves (Chainlink is smoothed, so 1-second moves understate it) | Price at the start | Last Chainlink tick |
| `lognormal-v3` | Same as v2 | 60 s average before the start, as TWAP markets settle | Last Chainlink tick |
| `lognormal-v4` | Same as v2 | Same as v3 | Chainlink's price now, estimated from the exchanges |

New models only get logged live from the moment they exist. To grade one on
older recordings, reprice them into a separate folder and calibrate that:

```powershell
uv run cbin reprice data --out data-repriced
uv run cbin calibrate data-repriced
```

## Reading the backtest report

The fill simulator models what usually makes backtests too optimistic:

| Friction | How it is simulated |
|---|---|
| Order delay | Orders are matched against the book as it was when they would have arrived (`--latency-ms`) |
| Taker orders | Walk the book level by level; liquidity taken stays used until the venue updates it |
| Maker orders | Wait behind the queue at their price. `--queue conservative` or `optimistic` brackets how cancellations help |
| Fees | Takers pay `shares × rate × (p(1 − p))^exponent` at each market's published rate; makers pay nothing |
| Settlement | Shares held at the end pay $1 or $0 from the recorded outcome |

| Column | Meaning |
|---|---|
| `fill %` | Shares filled out of shares ordered |
| `events`, `win %` | Markets traded that resolved, and the share that made money |
| `P&L $` | Ending value minus starting cash (open positions at their best bid) |
| `max DD $` | Largest fall from a previous high in account value |
| `mk 5s c` | Markout: cents per share the price moved for (+) or against (−) each fill 5 s later |

## Paper trading

`cbin paper` runs a strategy on live markets with simulated orders. Nothing is
sent to Polymarket and no account is used.

```powershell
uv run cbin paper --series btc-5m,eth-5m              # until Ctrl-C
uv run cbin paper --duration 14400 --set min_edge=0.05 # 4 hours, then settle and stop
uv run cbin paper-report                              # results of every saved session
```

- **Fills** come from the same simulator as backtests: an order reaches the
  live book after `--latency-ms` (150 by default) and gets whatever is there.
  It cannot tell how other traders would have reacted to a real order.
- **The account** starts at `--cash` ($1,000) for each session. An order it
  cannot pay for is not sent.
- **When a feed drops**, the affected market's book is forgotten until the feed
  is back, so nothing is filled at a frozen price. Without Chainlink the models
  make no predictions, so `fair-value-taker` does not trade; the status log
  says which feed is not working.
- **Stopping**: with `--duration`, new orders stop when the time is up and the
  session waits up to `--settle-wait` seconds for the markets it holds. Ctrl-C
  stops at once; `paper-report` looks up the missing outcomes later.
- **Everything is saved** in `data-paper/`: market data as in a recording, plus
  the tables `orders` and `fills`. So `cbin backtest data-paper` replays the
  same period. A strategy that reacts to events makes the same trades; one that
  works on a timer, like `fair-value-taker`, checks at slightly different moments
  and can differ a little. The replay also goes on trading through the time a
  session only spent waiting for results.

## Writing a strategy

A strategy is a `Strategy` subclass that uses only the `Context` it is given,
so the same code runs in backtests and in paper trading. Its settings
are a small dataclass, which the command line fills from `--set key=value`:

```powershell
uv run cbin strategies                                       # list strategies and settings
uv run cbin backtest data --set min_edge=0.05 --set stake=25 # change settings
```

The reference strategy, `fair-value-taker`, buys whichever side the model says
is cheap by at least `min_edge` after fees, and holds to the end.
[extending.md](extending.md#add-a-strategy) shows how to write and register a
new one.

## Findings so far

| Date | Finding |
|---|---|
| 2026-11-28 | Markets settle on Chainlink, not on an exchange; newly listed markets mention a TWAP |
| 2026-11-30 | Chainlink's price is smoothed: 5–30 s moves are 1.6–2.1× larger than 1 s moves imply |
| 2026-11-30 | Chainlink arrives ~1.4 s after Binance; Polymarket ~0.15 s after |
| 2026-11-30 | Fee rates differ by asset: 0.05 for BTC, 0.01 for ETH |
| 2026-11-30 | Order delay matters: the same trades made $107 (0 ms), $35 (150 ms), $20 (500 ms) over 10 markets |
| 2026-12-01 | Settlement compares a 60 s average at the end with a 60 s average before the start (68 of 69 markets; point prices 65) |
| 2026-12-01 | v1 and v2 trail the market by ~9–13% Brier, mostly in the last minute |
| 2026-12-01 | v3 (60 s average strike) trails the market by 4% overall; its probabilities are well calibrated (98% predictions came true 98% of the time). 78 markets. *Corrected 2026-12-29:* the claim that it beats the market in the last 30 s was wrong. It rested on 63 moments in 19 markets, 26 of them priced after the Chainlink feed had died |
| 2026-12-01 | The remaining gap is early in the window (2–5 minutes left), where the market seems to know more: the case for using faster exchange feeds |
| 2026-11-30 | Polymarket moved price feeds from RTDS to PolyBolt, which needs CLOB API credentials and a Chainlink Data Streams key. Recordings from about 13:49 UTC until the feed moved on 2026-12-01 have no Chainlink prices |
| 2026-12-01 | PolyBolt also streams Chainlink's own 60-second average, the exact number TWAP markets settle on; it is now recorded as `chainlink-twap` |
| 2026-12-01 | v3's strike, averaged from 1-second prices, matched Chainlink's own 60-second average at the window start to within 0.11 basis points (BTC) and 0.01 (ETH) |
| 2026-12-01 | Binance as a Chainlink stand-in (Feb–Nov 2026, 71,286 BTC 5-minute markets with official prices): Binance's 1-second close averaged over 3–5 s gets the outcome right on 97.6% of TWAP markets and 96.9% of point markets, but only about 90% and 87% of close calls (official move under 2 bp). The median error in (final − strike) is 0.22 bp (TWAP) and 0.39 bp (point). Binance (USDT) sits 7–9 bp above Chainlink (USD), which cancels out in the outcome |
| 2026-12-01 | Year-long grade (`grade-history`, 4,444 BTC 5-minute markets Feb–Nov, 1 in 16, 128k moments): v3's formula with the Binance stand-in is 4.1% worse than the market's last trade overall, the same gap as live v3 against the order-book mid. Away from close calls it is nearly level (−0.8%); with 2–5 minutes left −1.7%. It falls far behind in the last minute (−19% to −49%), where the stand-in's small errors decide the outcome, so that part says more about Binance than about the model. Stable month to month (−1.4% to −8.9%) |
| 2026-12-01 | Imported history: 95,569 BTC 5-minute markets from 2025-12-18 to 2026-12-01 (95% of windows; the rest never ran). Gamma's rules text marks markets from 2026-08-07 as TWAP and earlier ones as point-price. Official strike and final prices exist from 2026-02-19 (71,375 markets) and agree with every outcome |
| 2026-12-29 | Exchange prices show where Chainlink is before its tick arrives. Error against Chainlink's price for that second (Coinbase and Hyperliquid combined, ~2.3 h): BTC 0.38 bp instead of 0.88, ETH 0.49 instead of 1.06, SOL 0.53 instead of 1.05 |
| 2026-12-29 | v4 (v3 plus that estimate) over the year of history: 3.3% behind the market's last trade with the latest price, 4.5% behind with a price 1 s late and 5.0% with one 2 s late (v3 live: about 1.5 s), better in every resample of 4,428 markets. Away from close calls it is level with the market (+0.1%) |
| 2026-12-29 | v4 on the live recording: 4.2% behind the order-book mid against 4.8% for v3 (78 markets; 96% likely to be a real improvement, nearly all of it in the last minute) |
| 2026-12-29 | This computer's clock was 0.65 to 1.6 s fast during the November and December recordings, and 1.35 s fast on 2026-12-29 (Windows' time service was off). The three rows above correct for it. Uncorrected, v3 and v4 come out at 4.7% and 4.3%, so it did not change any conclusion |
| 2026-12-29 | Paper trading and replay agree: a test strategy placed 30 orders on live BTC and ETH markets, and replaying the recording gave the same price, size filled and status for all 30 |
| 2026-12-29 | Tried and dropped, on the year of history (chosen on Feb–Aug, checked on Sep–Nov): 5-minute and 1-hour volatility windows and blends of them, and momentum over 30 s to 5 min. None helped on the check months |

Still open: the exact fee formula, whether volatility is still underestimated
after fixing the rule, and this computer's clock accuracy (keep Windows Time on).

## Code layout

```text
src/crypto_binaries/
├── core/           events, event bus, clock, time helpers, credentials
├── venues/         one folder per data source: live feed + history download
├── instruments/    what is traded: Up or Down series and market discovery
├── marketdata/     order books, feed statistics
├── models/         probability formulas, live predictor
├── strategies/     strategy interface, registry, strategies
├── execution/      orders, fees, portfolio, fill simulator
├── engine/         live sessions, recorder, paper trading, replay, backtest, reprice
├── research/       calibration, proxy check, history grading
├── storage/        Parquet writer and reader
└── cli/            the cbin command, one file per group
```

[extending.md](extending.md) explains each folder and how to add a venue, an
instrument, a strategy, historical backtests and paper trading.

## Glossary

| Term | Meaning |
|---|---|
| Ask / bid | Lowest price someone will sell at / highest price someone will buy at |
| Backtest | Running a strategy on recorded data |
| Calibration | Whether predicted probabilities match how often things happen |
| Chainlink | A price oracle: a reference price built from many exchanges |
| Edge | Model value minus price, per share, after fees |
| Maker / taker | A maker order waits in the book; a taker order trades immediately |
| Markout | How the price moved after a fill |
| Order book | All waiting buy and sell orders at each price |
| Perpetual future | A futures contract with no expiry; often moves before spot prices |
| Strike | The starting price each market compares against |
| TWAP | Time-weighted average price |
| Volatility | How much a price typically moves |
