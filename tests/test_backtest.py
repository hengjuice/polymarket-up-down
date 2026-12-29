"""End to end: a synthetic recording replayed through the reference strategy and the CLI."""

import pytest

from crypto_binaries.engine.backtest import BacktestConfig, format_report, run_backtest, summarize
from crypto_binaries.cli import main
from crypto_binaries.storage.writer import ParquetSink
from crypto_binaries.strategies import FairValueTaker, FairValueTakerConfig
from factories import S, book, meta, resolution, tick

START = 1_000 * S
END = START + 300 * S
SLUG = "btc-updown-5m-1000"


def _write_recording(root, up_ask=0.50):
    """BTC drifts up from the strike, on Chainlink and one exchange, while the book still prices UP at 50 cents."""
    sink = ParquetSink(root)
    sink(meta(slug=SLUG, start_ns=START, end_ns=END, ts=START - 200 * S))
    for i, t in enumerate(range(START // S - 180, END // S + 1)):
        base = 60_000.0 if t < START // S else 60_000.0 * (1 + 0.00002 * (t - START // S))
        sink(tick("BTC", base * (1.0002 if i % 2 else 0.9998), t * S))
        sink(tick("BTC", base * 1.001, t * S, venue="coinbase"))
    for t in range(START // S, END // S, 10):
        ts = t * S + 1
        sink(book("UP", "ask", up_ask, 1_000, ts))
        sink(book("UP", "bid", up_ask - 0.02, 1_000, ts))
        sink(book("DOWN", "ask", 1 - up_ask + 0.02, 1_000, ts))
        sink(book("DOWN", "bid", 1 - up_ask, 1_000, ts))
    sink(resolution(SLUG, up_won=True, ts=END + 120 * S))
    sink.flush()
    sink.close()


@pytest.mark.parametrize("model", ["lognormal-v3", "lognormal-v4"])
def test_reference_strategy_buys_the_cheap_side_and_is_paid_at_resolution(tmp_path, model):
    _write_recording(tmp_path)
    strategy = FairValueTaker(config=FairValueTakerConfig(model=model, min_edge=0.03, stake=50.0))
    res = run_backtest(strategy, BacktestConfig(root=tmp_path, latency_ms=150))

    assert len(res.orders) == 1 and len(res.fills) == 1
    (decision,) = strategy.decisions
    assert decision.outcome == "UP" and decision.edge >= 0.03
    fill = res.fills[0]
    assert (fill.price, fill.size) == (0.50, pytest.approx(100.0))
    assert fill.ts_ns - decision.ts_ns == 150_000_000  # the order delay

    (ledger,) = res.ledgers
    assert ledger.resolved and ledger.outcome == "UP"
    fee = 100 * 0.05 * 0.25
    assert ledger.total == pytest.approx(50.0 - fee)
    s = summarize(res)
    assert s.pnl_total == pytest.approx(50.0 - fee)
    assert s.win_rate == 1.0 and s.events_resolved == 1
    assert "fair-value-taker" in format_report([res])


def test_no_trade_when_the_book_already_prices_the_move(tmp_path):
    _write_recording(tmp_path, up_ask=0.97)
    res = run_backtest(FairValueTaker(), BacktestConfig(root=tmp_path))
    assert res.orders == [] and res.ledgers == []
    assert summarize(res).pnl_total == 0.0


def test_cli_runs_one_backtest_per_delay(tmp_path, capsys):
    _write_recording(tmp_path)
    main(["backtest", str(tmp_path), "--latency-ms", "0,500", "--queue", "conservative"])
    out = capsys.readouterr().out
    assert "Runs (each row" in out
    rows = [line for line in out.splitlines() if line.strip().startswith(("0 ", "500 "))]
    assert len(rows) == 2
    assert SLUG in out
