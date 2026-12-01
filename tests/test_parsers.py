"""Feed parsers against payloads captured from the live venues."""

import json
import math

from crypto_binaries.core.events import BookEvent, PriceTick, RawMessage, Trade
from crypto_binaries.venues.binance.feed import parse_binance
from crypto_binaries.venues.chainlink.polybolt import ChainlinkFeed, parse_polybolt
from crypto_binaries.venues.coinbase.feed import parse_coinbase
from crypto_binaries.venues.hyperliquid.feed import parse_hyperliquid
from crypto_binaries.venues.polymarket.clob import parse_polymarket

TS = 1_795_833_461_118_000_000
UP = "10644494219892009298033076868081081823477781196339750122961430785382840754639"
DOWN = "34209718961417769233992216240042753028554212681533664277558516792522948386325"
MARKET = "0x7da72bf32e9d630ab1acf51cfdfc487b5b4ab2dfaa737a3937c608bac2b80af5"


def test_polybolt_spot_and_twap_updates():
    """PolyBolt messages captured on 2026-12-01."""
    symbols = {"btcusd": "BTC", "ethusd": "ETH"}
    spot = {"v": 1, "channel": "price.crypto", "seq": 4, "ts": 1796107708000,
            "payload": {"full_accuracy_value": "60396.5989264975", "source": "chainlink", "symbol": "btcusd",
                        "timestamp": 1796107708000, "value": 60396.5989264975}}
    twap = {"v": 1, "channel": "price.crypto.twap", "seq": 2, "ts": 1796107708000,
            "payload": {"full_accuracy_value": "60371.3810255503", "source": "chainlink", "symbol": "btcusd",
                        "timestamp": 1796107708000, "value": 60371.3810255503, "window_seconds": 60}}
    (a,) = parse_polybolt(spot, symbols, TS)
    assert a == PriceTick(venue="chainlink", kind="oracle", asset="BTC",
                          ts_exch_ns=1796107708000 * 1_000_000, ts_recv_ns=TS, price=60396.5989264975)
    (b,) = parse_polybolt(twap, symbols, TS)
    assert (b.venue, b.kind, b.asset, b.price) == ("chainlink-twap", "twap", "BTC", 60371.3810255503)

    other = json.loads(json.dumps(spot))
    other["payload"]["symbol"] = "solusd"
    assert parse_polybolt(other, symbols, TS) == []  # not subscribed
    fallback = json.loads(json.dumps(spot))
    fallback["payload"]["source"] = "pyth"
    assert parse_polybolt(fallback, symbols, TS)[0].venue == "pyth"  # never mixed into chainlink


def test_polybolt_acks_snapshots_and_errors():
    import pytest

    symbols = {"btcusd": "BTC"}
    assert parse_polybolt({"op": "authed", "rid": "a1"}, symbols, TS) == []
    assert parse_polybolt({"op": "subscribed", "channel": "price.crypto", "provider": "chainlink"}, symbols, TS) == []
    snapshot = {"v": 1, "channel": "price.crypto", "seq": 1, "ts": 1, "snapshot": True,
                "payload": {"data": [{"full_accuracy_value": "1", "timestamp": 1, "value": 1.0}]}}
    assert parse_polybolt(snapshot, symbols, TS) == []
    with pytest.raises(ConnectionError, match="chainlink_key_required"):
        parse_polybolt({"op": "error", "code": "chainlink_key_required", "status": 4010,
                        "channel": "price.crypto"}, symbols, TS)


class _FakeSocket:
    def __init__(self, replies):
        self.sent, self.replies = [], list(replies)

    async def send(self, frame):
        self.sent.append(json.loads(frame))

    async def recv(self):
        return json.dumps(self.replies.pop(0))


def _feed():
    from crypto_binaries.core.bus import Bus
    from crypto_binaries.core.credentials import PolyBoltCredentials

    creds = PolyBoltCredentials("k", "s", "p", "c")
    return ChainlinkFeed(Bus(), ["BTC", "ETH"], credentials=creds)


def test_polybolt_handshake_signs_in_then_subscribes():
    import asyncio

    ws = _FakeSocket([{"op": "pong"}, {"op": "authed", "rid": "a1"}])
    asyncio.run(_feed().handshake(ws))
    auth, sub = ws.sent
    assert auth["op"] == "auth" and auth["chainlink_api_key"] == "c"
    assert auth["auth"] == {"apiKey": "k", "secret": "s", "passphrase": "p"}
    assert sub["op"] == "subscribe"
    assert {(s["channel"], s["filter"]["symbol"]) for s in sub["subscriptions"]} == {
        ("price.crypto", "btcusd"), ("price.crypto.twap", "btcusd"),
        ("price.crypto", "ethusd"), ("price.crypto.twap", "ethusd"),
    }
    assert all(s["filter"]["provider"] == "chainlink" for s in sub["subscriptions"])


def test_polybolt_refused_sign_in_raises_without_subscribing():
    import asyncio

    import pytest

    ws = _FakeSocket([{"op": "error", "code": "auth_invalid", "rid": "a1"}])
    with pytest.raises(ConnectionError, match="auth_invalid"):
        asyncio.run(_feed().handshake(ws))
    assert [m["op"] for m in ws.sent] == ["auth"]


def test_credentials_from_dotenv(tmp_path, monkeypatch):
    import pytest

    from crypto_binaries.core.credentials import MissingCredentials, PolyBoltCredentials, load_dotenv

    for name in PolyBoltCredentials.NAMES:
        monkeypatch.delenv(name, raising=False)
    env = tmp_path / ".env"
    env.write_text("# comment\nPOLYMARKET_API_KEY=k\nPOLYMARKET_API_SECRET='s'\nPOLYMARKET_API_PASSPHRASE=p\n"
                   "CHAINLINK_API_KEY=\n", encoding="utf-8")
    loaded = load_dotenv(env)
    assert sorted(loaded) == ["POLYMARKET_API_KEY", "POLYMARKET_API_PASSPHRASE", "POLYMARKET_API_SECRET"]
    with pytest.raises(MissingCredentials, match="CHAINLINK_API_KEY"):
        PolyBoltCredentials.from_env()
    monkeypatch.setenv("CHAINLINK_API_KEY", "c")
    creds = PolyBoltCredentials.from_env()
    assert creds.api_secret == "s" and "s" not in repr(creds).replace("Credentials", "")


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
