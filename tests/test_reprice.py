import pytest

from crypto_binaries.research.calibration import load_scored
from crypto_binaries.cli import main
from crypto_binaries.storage.reader import read_table
from crypto_binaries.storage.writer import ParquetSink
from crypto_binaries.engine.reprice import reprice, resolve_models
from factories import S, book, meta, resolution, tick

START = 1_000 * S
END = START + 300 * S
SLUG = "btc-updown-5m-1000"


def _write_recording(root):
    sink = ParquetSink(root)
    sink(meta(slug=SLUG, start_ns=START, end_ns=END, ts=START - 200 * S, rule="twap"))
    for i, t in enumerate(range(START // S - 180, END // S + 1)):
        sink(tick("BTC", 60_000.0 * (1.0002 if i % 2 else 0.9998) + (t - START // S), t * S))
    for t in range(START // S, END // S, 10):
        sink(book("UP", "bid", 0.48, 100, t * S + 1))
        sink(book("UP", "ask", 0.52, 100, t * S + 1))
        sink(book("DOWN", "ask", 0.50, 100, t * S + 1))
    sink(resolution(SLUG, up_won=True, ts=END + 120 * S))
    sink.flush()
    sink.close()


def test_reprice_prices_every_model_at_the_same_moments(tmp_path):
    rec, out = tmp_path / "data", tmp_path / "out"
    _write_recording(rec)
    res = reprice(rec, out, every_s=5.0)

    preds = read_table(out, "predictions").table.to_pylist()
    by_model = {}
    for p in preds:
        by_model.setdefault(p["model"], []).append(p["ts_recv_ns"])
    assert sorted(by_model) == ["lognormal-v1", "lognormal-v2", "lognormal-v3"]
    assert by_model["lognormal-v1"] == by_model["lognormal-v2"] == by_model["lognormal-v3"]
    mids = [p["up_mid"] for p in preds if p["up_mid"] == p["up_mid"]]  # skip NaN: no book yet
    assert mids and all(m == pytest.approx(0.50) for m in mids)
    assert (res.markets, res.resolutions, res.predictions) == (1, 1, len(preds))

    loaded = load_scored(out)
    assert loaded.models == ["lognormal-v1", "lognormal-v2", "lognormal-v3"]
    assert loaded.unmatched_instants == 0 and {r.slug for r in loaded.rows} == {SLUG}


def test_reprice_refuses_to_mix_with_existing_data(tmp_path):
    rec = tmp_path / "data"
    _write_recording(rec)
    with pytest.raises(ValueError, match="different folder"):
        reprice(rec, rec)
    with pytest.raises(ValueError, match="already has files"):
        reprice(rec, tmp_path)  # tmp_path already contains data/
    with pytest.raises(ValueError, match="unknown models"):
        resolve_models(["lognormal-v9"])


def test_cli_reprice_then_calibrate(tmp_path, capsys):
    rec = tmp_path / "data"
    _write_recording(rec)
    main(["reprice", str(rec), "--models", "lognormal-v2,lognormal-v3"])
    out = capsys.readouterr().out
    assert "-repriced" in out and "Compare the models" in out
    main(["calibrate", str(tmp_path / "data-repriced")])
    report = capsys.readouterr().out
    assert "lognormal-v2, lognormal-v3" in report
