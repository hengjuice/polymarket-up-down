"""Feed parsers against payloads captured from the live venues on 2026-11-28."""

import json
import math

from crypto_binaries.events import BookEvent, PriceTick, RawMessage, Trade
from crypto_binaries.feeds.binance import parse_binance
from crypto_binaries.feeds.chainlink import parse_chainlink
from crypto_binaries.feeds.coinbase import parse_coinbase
from crypto_binaries.feeds.hyperliquid import parse_hyperliquid
from crypto_binaries.feeds.polymarket import parse_polymarket

TS = 1_795_833_461_118_000_000
UP = "10644494219892009298033076868081081823477781196339750122961430785382840754639"
DOWN = "34209718961417769233992216240042753028554212681533664277558516792522948386325"
MARKET = "0x7da72bf32e9d630ab1acf51cfdfc487b5b4ab2dfaa737a3937c608bac2b80af5"


def test_chainlink_update_kept_for_wanted_symbol_only():
    symbols = {"btc/usd": "BTC"}
    btc = {
        "connection_id": "x",
        "payload": {"full_accuracy_value": "59959531921260230000000", "symbol": "btc/usd",
                    "timestamp": 1795833458000, "value": 59959.53192126023},
        "timestamp": 1795833458953,
        "topic": "crypto_prices_chainlink",
        "type": "update",
    }
    hype = json.loads(json.dumps(btc))
    hype["payload"]["symbol"] = "hype/usd"

    (tick,) = parse_chainlink(btc, symbols, TS)
    assert tick == PriceTick(venue="chainlink", kind="oracle", asset="BTC",
                             ts_exch_ns=1795833458000 * 1_000_000, ts_recv_ns=TS,
                             price=59959.53192126023)
    assert parse_chainlink(hype, symbols, TS) == []
    assert parse_chainlink({"topic": "crypto_prices", "type": "update", "payload": btc["payload"]},
                           symbols, TS) == []


def test_chainlink_rejection_is_raised_not_ignored():
    """The reply RTDS has sent to every price subscription since 2026-11-30."""
    import pytest

    msg = {"body": {"message": "Price topics moved to PolyBolt (wss://ws-live-v2.polymarket.com/ws), please visit "
                               "https://docs.polymarket.com/migrate/rtds-to-polybolt to learn more"},
           "statusCode": 400}
    with pytest.raises(ConnectionError, match="moved to PolyBolt"):
        parse_chainlink(msg, {"btc/usd": "BTC"}, TS)


def test_polymarket_price_change_produces_delta_rows():
    msg = {
        "market": MARKET,
        "price_changes": [
            {"asset_id": UP, "price": "0.25", "size": "1043.29", "side": "BUY",
             "hash": "h1", "best_bid": "0.25", "best_ask": "0.26"},
            {"asset_id": DOWN, "price": "0.75", "size": "1043.29", "side": "SELL",
             "hash": "h2", "best_bid": "0.74", "best_ask": "0.75"},
        ],
        "timestamp": "1795833401815",
        "event_type": "price_change",
    }
    up, down = parse_polymarket(msg, TS)
    assert isinstance(up, BookEvent)
    assert (up.asset_id, up.action, up.side, up.price, up.size) == (UP, "delta", "bid", 0.25, 1043.29)
    assert (up.best_bid, up.best_ask) == (0.25, 0.26)
    assert up.ts_exch_ns == 1795833401815 * 1_000_000
    assert (down.asset_id, down.side) == (DOWN, "ask")


def test_polymarket_book_snapshot_in_list_becomes_clear_plus_levels():
    msg = [{
        "market": MARKET, "asset_id": UP, "timestamp": "1795833401815", "hash": "x",
        "bids": [{"price": "0.01", "size": "7807.03"}, {"price": "0.25", "size": "10"}],
        "asks": [{"price": "0.26", "size": "5"}, {"price": "0.99", "size": "100"}],
        "event_type": "book",
    }]
    rows = parse_polymarket(msg, TS)
    assert [r.action for r in rows] == ["clear", "level", "level", "level", "level"]
    assert rows[0].best_bid == 0.25 and rows[0].best_ask == 0.26
    assert {(r.side, r.price) for r in rows[1:]} == {("bid", 0.01), ("bid", 0.25), ("ask", 0.26), ("ask", 0.99)}


def test_polymarket_trade_and_unknown_types():
    trade = {"event_type": "last_trade_price", "asset_id": UP, "market": MARKET, "price": "0.26",
             "size": "50", "side": "BUY", "timestamp": "1795833401900", "fee_rate_bps": "1000"}
    (t,) = parse_polymarket(trade, TS)
    assert isinstance(t, Trade)
    assert (t.venue, t.kind, t.asset, t.price, t.size, t.side) == ("polymarket", "binary", UP, 0.26, 50.0, "buy")

    (raw,) = parse_polymarket({"event_type": "tick_size_change", "asset_id": UP, "new_tick_size": "0.001"}, TS)
    assert isinstance(raw, RawMessage) and raw.event_type == "tick_size_change"
    assert json.loads(raw.payload)["new_tick_size"] == "0.001"

    assert parse_polymarket({"event_type": "best_bid_ask", "asset_id": UP}, TS) == []


def test_binance_book_ticker_and_agg_trade():
    symbols = {"BTCUSDT": "BTC"}
    book = {"stream": "btcusdt@bookTicker", "data": {
        "e": "bookTicker", "u": 12263380808568, "s": "BTCUSDT", "ps": "BTCUSDT", "b": "60010.00",
        "B": "7.405", "a": "60010.10", "A": "1.814", "T": 1795833400583, "E": 1795833400583, "st": 1}}
    (tick,) = parse_binance(book, symbols, TS)
    assert (tick.venue, tick.kind, tick.asset, tick.bid, tick.ask) == ("binance", "perp", "BTC", 60010.0, 60010.1)
    assert math.isnan(tick.price)

    agg = {"stream": "btcusdt@aggTrade", "data": {
        "e": "aggTrade", "E": 1795833400600, "s": "BTCUSDT", "a": 99, "p": "60010.10", "q": "0.5",
        "f": 1, "l": 2, "T": 1795833400599, "m": True}}
    (trade,) = parse_binance(agg, symbols, TS)
    assert (trade.price, trade.size, trade.side, trade.trade_id) == (60010.1, 0.5, "sell", "99")


def test_coinbase_ticker_emits_quote_and_trade():
    msg = {"type": "ticker", "sequence": 1, "product_id": "BTC-USD", "price": "59955.8",
           "best_bid": "59955.80", "best_bid_size": "0.0457", "best_ask": "59955.81",
           "best_ask_size": "0.1424", "side": "sell", "time": "2026-11-28T02:36:42.513326Z",
           "trade_id": 1150138770, "last_size": "0.00000005"}
    quote, trade = parse_coinbase(msg, {"BTC-USD": "BTC"}, TS)
    assert quote.ts_exch_ns == 1795833402513326000
    assert (quote.price, quote.bid, quote.ask) == (59955.8, 59955.8, 59955.81)
    assert (trade.size, trade.side, trade.trade_id) == (5e-08, "sell", "1150138770")
    assert parse_coinbase({"type": "subscriptions"}, {"BTC-USD": "BTC"}, TS) == []


def test_hyperliquid_bbo_and_trades():
    bbo = {"channel": "bbo", "data": {"coin": "BTC", "time": 1795833401813, "bbo": [
        {"px": "60003.0", "sz": "10.328", "n": 35}, {"px": "60004.0", "sz": "0.25601", "n": 4}]}}
    (tick,) = parse_hyperliquid(bbo, {"BTC"}, TS)
    assert (tick.bid, tick.ask, tick.bid_size) == (60003.0, 60004.0, 10.328)

    one_sided = {"channel": "bbo", "data": {"coin": "BTC", "time": 1, "bbo": [None, {"px": "1", "sz": "2", "n": 1}]}}
    (tick,) = parse_hyperliquid(one_sided, {"BTC"}, TS)
    assert math.isnan(tick.bid) and tick.ask == 1.0

    trades = {"channel": "trades", "data": [
        {"coin": "BTC", "side": "B", "px": "60004.0", "sz": "0.1", "time": 1795833401900, "tid": 7},
        {"coin": "ETH", "side": "A", "px": "3000", "sz": "1", "time": 1795833401900, "tid": 8}]}
    (trade,) = parse_hyperliquid(trades, {"BTC"}, TS)
    assert (trade.side, trade.price, trade.trade_id) == ("buy", 60004.0, "7")
    assert parse_hyperliquid({"channel": "subscriptionResponse", "data": {}}, {"BTC"}, TS) == []
