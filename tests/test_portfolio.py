import pytest

from crypto_binaries.marketdata.book import BookStore
from crypto_binaries.core.bus import Bus
from crypto_binaries.core.events import BookEvent
from crypto_binaries.execution import BUY, MAKER, SELL, TAKER, FeeModel, Fill, Portfolio
from factories import book, meta, resolution


def test_fee_curve_and_options():
    m = meta(fee_rate=0.05)
    fees = FeeModel()
    assert fees.taker_fee(100, 0.5, m) == pytest.approx(1.25)  # 100 * 0.05 * 0.25
    assert fees.taker_fee(100, 0.9, m) == pytest.approx(0.45)  # smaller near the extremes
    assert fees.maker_fee(100, 0.5, m) == 0.0
    assert FeeModel(maker_rebates=True).maker_fee(100, 0.5, m) == pytest.approx(-0.25)  # 20% of 1.25
    assert FeeModel(enabled=False).taker_fee(100, 0.5, m) == 0.0
    assert FeeModel(rate_override=0.01).taker_fee(100, 0.5, m) == pytest.approx(0.25)


def _fill(token, side, price, size, fee=0.0):
    return Fill(order_id=1, token=token, slug="btc-updown-5m-1000", side=side, price=price, size=size,
                fee=fee, liquidity=TAKER, ts_ns=0)


def test_portfolio_splits_trading_settlement_and_fees():
    bus = Bus()
    books = BookStore()
    bus.subscribe(books, BookEvent)
    pf = Portfolio(bus, start_cash=1000.0)
    bus.publish(meta())
    pf.apply_fill(_fill("UP", BUY, 0.60, 100, fee=1.20))
    pf.apply_fill(_fill("UP", SELL, 0.70, 40, fee=0.84))
    assert pf.position("UP") == pytest.approx(60)
    assert pf.cash == pytest.approx(1000 - 60 - 1.20 + 28 - 0.84)

    bus.publish(book("UP", "bid", 0.80, 10, 1))
    assert pf.equity(books) == pytest.approx(pf.cash + 60 * 0.80)

    bus.publish(resolution("btc-updown-5m-1000", True, 2))
    ledger = pf.ledgers["btc-updown-5m-1000"]
    assert ledger.resolved and ledger.outcome == "UP"
    assert ledger.trading_pnl == pytest.approx(4.0)  # 40 * (0.70 - 0.60)
    assert ledger.settlement_pnl == pytest.approx(24.0)  # 60 * (1 - 0.60)
    assert ledger.total == pytest.approx(28.0 - 2.04)
    assert pf.cash == pytest.approx(1000 + ledger.total)
    assert pf.open_positions() == {}


def test_losing_side_settles_at_zero_and_maker_rebate_is_income():
    bus = Bus()
    pf = Portfolio(bus)
    bus.publish(meta())
    pf.apply_fill(Fill(order_id=1, token="DOWN", slug="btc-updown-5m-1000", side=BUY, price=0.30,
                       size=50, fee=-0.1, liquidity=MAKER, ts_ns=0))
    bus.publish(resolution("btc-updown-5m-1000", True, 2))
    ledger = pf.ledgers["btc-updown-5m-1000"]
    assert ledger.settlement_pnl == pytest.approx(-15.0)
    assert ledger.total == pytest.approx(-14.9)
