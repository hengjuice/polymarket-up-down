import math

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from crypto_binaries.bus import Bus
from crypto_binaries.calibration import brier, load_scored, log_loss, reliability, report
from crypto_binaries.events import Prediction, Resolution
from crypto_binaries.record.reader import read_table
from crypto_binaries.record.writer import ParquetSink


def test_brier_and_log_loss_known_values():
    assert brier([0.5, 0.5], [1, 0]) == pytest.approx(0.25)
    assert brier([1.0, 0.0], [1, 0]) == 0.0
    assert log_loss([0.5], [1]) == pytest.approx(math.log(2))
    assert math.isnan(brier([], []))


def test_reliability_bins():
    bins = reliability([0.05, 0.08, 0.95, 0.99], [0, 1, 1, 1], bins=10)
    assert [(b.lo, b.n) for b in bins] == [(0.0, 2), (0.9, 2)]
    assert bins[0].freq == 0.5 and bins[1].freq == 1.0


def _pred(slug, tau, p_point, p_twap, mid, rule="point"):
    return Prediction(
        model="lognormal-v1", slug=slug, series="btc-5m", asset="BTC", settle_rule=rule,
        ts_recv_ns=1, tau_s=tau, strike=100.0, strike_ts_ns=1, spot=100.0, spot_ts_ns=1,
        sigma=0.0003, twap_window_s=60, realized_avg=math.nan, p_point=p_point, p_twap=p_twap,
        up_bid=mid - 0.01, up_ask=mid + 0.01, up_mid=mid,
    )


def test_end_to_end_report_from_recorded_files(tmp_path):
    bus = Bus()
    sink = ParquetSink(tmp_path)
    bus.subscribe(sink)
    # Event A resolved UP: model confident and right, market lukewarm.
    bus.publish(_pred("a", 200, 0.80, 0.85, 0.60))
    bus.publish(_pred("a", 20, 0.95, 0.97, 0.70))
    # Event B resolved DOWN, uses the TWAP rule: p_rule should be p_twap.
    bus.publish(_pred("b", 100, 0.40, 0.20, 0.50, rule="twap"))
    # Event C has no resolution yet.
    bus.publish(_pred("c", 100, 0.5, 0.5, 0.5))
    bus.publish(Resolution(slug="a", condition_id="x", end_ns=0, up_price=1.0, down_price=0.0, ts_recv_ns=1))
    bus.publish(Resolution(slug="b", condition_id="y", end_ns=0, up_price=0.0, down_price=1.0, ts_recv_ns=1))
    sink.flush()
    sink.close()

    rows, counts = load_scored(tmp_path)
    assert {r.slug for r in rows} == {"a", "b"}
    assert counts["unresolved_events"] == 1
    b = next(r for r in rows if r.slug == "b")
    assert (b.p_rule, b.y) == (0.20, 0.0)

    text = report(rows, counts)
    assert "Scored 3 predictions on 2 resolved events" in text
    assert "WARNING: only 2 events" in text
    assert "model (rule)" in text and "market mid" in text
    # Model beat the market on these rows, so skill must be positive.
    model_line = next(line for line in text.splitlines() if line.strip().startswith("model (rule)"))
    assert "+" in model_line


def test_report_with_nothing_to_score():
    assert "Nothing to score yet" in report([], {})


def test_reader_unifies_schemas_and_skips_open_files(tmp_path):
    d = tmp_path / "markets" / "date=2026-11-30"
    d.mkdir(parents=True)
    pq.write_table(pa.table({"slug": ["old"], "fee_rate": [0.05]}), d / "a.parquet")
    pq.write_table(pa.table({"slug": ["new"], "fee_rate": [0.01], "settle_rule": ["twap"]}), d / "b.parquet")
    (d / "c.parquet").write_bytes(b"PAR1 not finished")  # a file still being written

    read = read_table(tmp_path, "markets")
    assert (read.files, read.skipped) == (3, 1)
    rows = sorted(read.table.to_pylist(), key=lambda r: r["slug"])
    assert rows == [
        {"slug": "new", "fee_rate": 0.01, "settle_rule": "twap"},
        {"slug": "old", "fee_rate": 0.05, "settle_rule": None},
    ]
    assert read_table(tmp_path, "missing").table is None
