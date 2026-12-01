from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from crypto_binaries.core.bus import Bus
from crypto_binaries.core.events import BookEvent, MarketMeta, PriceTick, Resolution, Trade
from crypto_binaries.storage.writer import ParquetSink
from crypto_binaries.core.clock import SimLoop
from crypto_binaries.engine.replay import StreamFilter, _ordered_files, load_stream
from factories import S, book, meta, resolution, tick, trade


def _record(root, events):
    sink = ParquetSink(root)
    for ev in events:
        sink(ev)
    sink.flush()
    sink.close()


def test_stream_merges_tables_in_arrival_order_with_market_first_on_ties(tmp_path):
    _record(tmp_path, [
        tick("BTC", 100.0, 5 * S),
        meta(ts=5 * S),  # same instant as the tick: market details come first
        book("UP", "ask", 0.6, 10, 3 * S),
        trade("UP", 0.6, 1, 4 * S),
        resolution("btc-updown-5m-1000", True, 9 * S),
    ])
    kinds = [type(ev).__name__ for _, _, ev in load_stream(tmp_path)]
    assert kinds == ["BookEvent", "Trade", "MarketMeta", "PriceTick", "Resolution"]


def test_series_filter_keeps_only_that_series_data(tmp_path):
    _record(tmp_path, [
        meta(ts=1),
        meta(slug="eth-updown-5m-1000", series="eth-5m", asset="ETH", up="EUP", down="EDOWN", ts=1),
        book("UP", "ask", 0.6, 10, 2), book("EUP", "ask", 0.4, 10, 2),
        tick("BTC", 1.0, 3), tick("ETH", 1.0, 3),
        trade("UP", 0.6, 1, 4), trade("EUP", 0.4, 1, 4),
        trade("BTC", 100.0, 1, 4, venue="binance", kind="perp"),
        trade("ETH", 100.0, 1, 4, venue="binance", kind="perp"),
        resolution("btc-updown-5m-1000", True, 5), resolution("eth-updown-5m-1000", False, 5),
    ])
    events = [ev for _, _, ev in load_stream(tmp_path, StreamFilter(series=frozenset({"btc-5m"})))]
    assert [e.series for e in events if isinstance(e, MarketMeta)] == ["btc-5m"]
    assert [e.asset_id for e in events if isinstance(e, BookEvent)] == ["UP"]
    assert [e.asset for e in events if isinstance(e, PriceTick)] == ["BTC"]
    assert sorted(e.asset for e in events if isinstance(e, Trade)) == ["BTC", "UP"]
    assert [e.slug for e in events if isinstance(e, Resolution)] == ["btc-updown-5m-1000"]


def test_up_book_only_drops_down_token_books(tmp_path):
    _record(tmp_path, [
        meta(ts=1),
        book("UP", "ask", 0.6, 10, 2), book("DOWN", "ask", 0.4, 10, 2),
        trade("DOWN", 0.4, 1, 3),
    ])
    events = [ev for _, _, ev in load_stream(tmp_path, StreamFilter(up_book_only=True))]
    assert [e.asset_id for e in events if isinstance(e, BookEvent)] == ["UP"]
    assert [e.asset for e in events if isinstance(e, Trade)] == ["DOWN"]  # trades are untouched


def test_time_window_and_old_files_without_new_columns(tmp_path):
    _record(tmp_path, [tick("BTC", float(i), i * S) for i in range(10)])
    old = meta(ts=2 * S)
    row = {f: [getattr(old, f)] for f in old.__struct_fields__ if f != "settle_rule"}
    d = tmp_path / "markets" / "date=2026-11-30"
    d.mkdir(parents=True)
    pq.write_table(pa.table(row), d / "markets-20261130T000000Z.parquet")

    events = [ev for _, _, ev in load_stream(tmp_path, StreamFilter(start_ns=2 * S, end_ns=5 * S))]
    assert [e.price for e in events if isinstance(e, PriceTick)] == [2.0, 3.0, 4.0]
    (m,) = [e for e in events if isinstance(e, MarketMeta)]
    assert m.settle_rule == "point"  # column missing in the old file


def test_restart_files_are_read_after_the_original_window_file(tmp_path):
    d = tmp_path / "prices" / "date=2026-11-30"
    d.mkdir(parents=True)
    names = ["prices-20261130T000500Z.parquet", "prices-20261130T000000Z-1.parquet",
             "prices-20261130T000000Z.parquet"]
    for n in names:
        (d / n).write_bytes(b"")
    assert [p.name for p in _ordered_files(tmp_path / "prices")] == [
        "prices-20261130T000000Z.parquet", "prices-20261130T000000Z-1.parquet", "prices-20261130T000500Z.parquet",
    ]


def test_sim_loop_delivers_events_before_timers_due_at_the_same_instant():
    bus = Bus()
    loop = SimLoop(bus)
    log = []
    bus.subscribe(lambda ev: log.append(("event", ev.ts_recv_ns // S)))
    loop.every(2.0, lambda now: log.append(("every", now // S)))
    loop.call_at(3 * S, lambda now: log.append(("once", now // S)))
    loop.call_at(99 * S, lambda now: log.append(("late", now // S)))  # after the data: never fires
    loop.run([(t * S, 0, tick("BTC", 1.0, t * S)) for t in (1, 3, 5)])
    # Timers due at 3 s fire after the event stamped 3 s, in the order they were scheduled.
    assert log == [
        ("event", 1), ("event", 3), ("once", 3), ("every", 3), ("event", 5), ("every", 5),
    ]
    assert loop.events == 3
