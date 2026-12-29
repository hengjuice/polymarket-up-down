# polymarket-up-down

Research tools for Polymarket's 5- and 15-minute crypto **Up or Down** markets:
record live data, grade a pricing model against real outcomes, and backtest
strategies with realistic fills. Paper trading only; no real orders are sent.

## How the markets work

Every 5 minutes Polymarket opens a market asking whether Bitcoin (or ETH, SOL,
...) will finish the window higher than it started. **UP** and **DOWN** tokens
trade between $0 and $1, and the winning side pays **$1**. A token's price is
the market's guess at the probability.

The deciding price is **Chainlink's**, averaged over 60 seconds at both ends:

![How a market settles](docs/market.svg)

If you can estimate the chance of UP better than the market's price does, you
can buy whichever side is too cheap. This project is about finding out whether
that is possible.

## Quick start

Install [uv](https://docs.astral.sh/uv/), then:

```powershell
uv sync                    # install
uv run pytest              # run the tests

# once: the Chainlink feed needs credentials (see "Credentials" below)
Copy-Item .env.example .env   # then add your Chainlink key to .env
uv run --with py-clob-client python scripts/get_clob_creds.py

uv run cbin record --series btc-5m,eth-5m --feeds chainlink,coinbase,hyperliquid   # leave running for hours
uv run cbin inspect data   # what has been recorded
uv run cbin calibrate data # how good is the model?
uv run cbin backtest data  # would a strategy make money?
uv run cbin paper          # run the strategy live with pretend money (Ctrl-C stops it)
uv run cbin paper-report   # how did it do?
```

Results only mean something after about **50 resolved markets** (4 hours or
more of recording).

### Credentials

Polymarket serves Chainlink prices through its PolyBolt feed, which needs two
things in `.env` (never committed):

- **Chainlink Data Streams key**: create Data Streams credentials in the
  Chainlink app and use the value labelled *Username* as `CHAINLINK_API_KEY`.
- **Polymarket CLOB API credentials**: `scripts/get_clob_creds.py` creates
  them and writes them to `.env`. With `POLYMARKET_PRIVATE_KEY` empty it uses
  a new key holding no funds. (The *Relayer API keys* in Polymarket's settings
  are a different kind of key and do not work here.)

## How it works

**Recording.** Every piece of live data becomes an event on one bus. The
recorder saves all of it, and the model predicts every market every 5 seconds.

![Recording live data](docs/live.svg)

**Backtesting.** A recording is replayed in the order it arrived. A strategy
trades against it, and the fill simulator decides what each order would really
have been filled at, after delay, queue position and fees.

![Backtesting a strategy](docs/backtest.svg)

## Commands

| Command | What it does |
|---|---|
| `cbin record` | Streams live data to `data/` until stopped. `--series btc-5m,eth-15m` picks markets; `--feeds` picks price feeds |
| `cbin inspect` | Counts what is in a recording |
| `cbin calibrate` | Scores the model's predictions against outcomes and against the market's own prices |
| `cbin reprice` | Re-runs the models over a recording into a new folder, so new models can be graded on old data |
| `cbin import markets` | Downloads every past market since Dec 2025 with its outcome and official strike and final price into `history/` |
| `cbin import binance` | Downloads Binance's free 1-second prices into `history/` |
| `cbin proxy-check` | Scores Binance-based stand-ins for Chainlink against the official strike and final prices |
| `cbin import trades` | Downloads every Polymarket trade of imported markets (`--every 16` samples 1 market in 16) |
| `cbin grade-history` | Grades the model over imported history against the market's own trade prices |
| `cbin backtest` | Replays a recording through a strategy. `--set min_edge=0.05` changes a setting; `--latency-ms 0,150,500` compares order delays |
| `cbin paper` | Runs a strategy on live data with simulated orders. Takes the same `--strategy` and `--set` options as `backtest`; records everything to `data-paper/` |
| `cbin paper-report` | Shows the results of saved paper sessions, looking up any outcomes that were missed |
| `cbin strategies` | Lists the strategies and their settings |

Every option is listed by `uv run cbin <command> --help`.

## Where things stand

| | |
|---|---|
| **Data** | Recording works, including Chainlink's own 60-second average (via PolyBolt). Recordings from 2026-11-30 13:49 to 2026-12-01 have no Chainlink prices (feed moved) |
| **Model** | v4 estimates where Chainlink is now from exchange prices. It is 4.2% behind the market live (v3: 4.8%, 78 markets) and 3.3% behind over a year of history (v3: about 4.7%, 4,428 markets). It does not beat the market yet |
| **Backtests** | Work. Order speed matters: the same trades made $107 with no delay and $20 with 500 ms |

## Next steps

- [x] Recorder
- [x] Model grading (calibration)
- [x] Replay engine and fill simulator
- [x] Model v3: price the real settlement rule
- [x] Move the Chainlink feed to PolyBolt
- [x] Model v4: use faster exchange feeds to anticipate Chainlink
- [x] Live paper trading
- [ ] A strategy that beats the market
- [ ] More markets (ETH, SOL, XRP, 15-minute, Kalshi)

## More

- [docs/guide.md](docs/guide.md): each feed, the files written to `data/`, how
  to read the reports, findings so far, and a glossary.
- [docs/extending.md](docs/extending.md): how the code is organised, and how to
  add a venue, an instrument, a strategy, or paper trading.
