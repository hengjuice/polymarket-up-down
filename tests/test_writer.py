import pyarrow.parquet as pq

from crypto_binaries.core.bus import Bus
from crypto_binaries.core.events import ALL_EVENT_TYPES, PriceTick, Trade
from crypto_binaries.storage.writer import ParquetSink, arrow_schema


def test_every_event_type_has_an_arrow_schema():
    for cls in ALL_EVENT_TYPES:
        schema = arrow_schema(cls)
        assert "TABLE" not in schema.names
        assert "ts_recv_ns" in schema.names


def test_sink_round_trip_through_bus(tmp_path):
    bus = Bus()
    sink = ParquetSink(tmp_path, rotate_s=300)
    bus.subscribe(sink)
    bus.publish(PriceTick(venue="chainlink", kind="oracle", asset="BTC", ts_exch_ns=1, ts_recv_ns=2, price=60000.5))
    bus.publish(PriceTick(venue="binance", kind="perp", asset="BTC", ts_exch_ns=3, ts_recv_ns=4, bid=1.0, ask=2.0))
    bus.publish(Trade(venue="binance", kind="perp", asset="BTC", ts_exch_ns=5, ts_recv_ns=6,
                      price=1.5, size=0.1, side="buy", trade_id="9"))
    sink.flush()
    sink.close()

    prices = pq.read_table(tmp_path / "prices").to_pylist()
    assert [p["venue"] for p in prices] == ["chainlink", "binance"]
    assert prices[0]["price"] == 60000.5
    trades = pq.read_table(tmp_path / "trades").to_pylist()
    assert trades[0]["trade_id"] == "9"
    assert sink.rows_written == {"prices": 2, "trades": 1}


def test_bus_isolates_failing_handler():
    bus = Bus()
    seen = []

    def boom(_):
        raise RuntimeError("bad handler")

    bus.subscribe(boom)
    bus.subscribe(seen.append, Trade)
    t = Trade(venue="x", kind="spot", asset="BTC", ts_exch_ns=0, ts_recv_ns=0, price=1, size=1, side="")
    bus.publish(t)
    assert seen == [t] and bus.handler_errors == 1
