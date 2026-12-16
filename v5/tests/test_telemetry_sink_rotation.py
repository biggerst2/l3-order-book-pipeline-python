"""TelemetrySink rotates log at max_bytes and counters work."""
from __future__ import annotations

import json
from pathlib import Path

from v5.daemon.telemetry import TelemetrySink


def test_telemetry_sink_basic_emit_and_counters(tmp_path: Path):
    sink = TelemetrySink(tmp_path / "tel.log", max_bytes=1_000_000, backup_count=3)
    sink.emit("a", "foo", ts_ns=1000, detail={"x": 1})
    sink.emit("a", "foo", ts_ns=2000, detail={"x": 2})
    sink.emit("b", "bar", ts_ns=3000, detail={"y": 3})

    snap = sink.metrics_snapshot()
    assert snap["counters"]["a/foo"] == 2
    assert snap["counters"]["b/bar"] == 1
    sink.close()


def test_telemetry_sink_rotates_at_max_bytes(tmp_path: Path):
    log_path = tmp_path / "rot.log"
    sink = TelemetrySink(log_path, max_bytes=1024, backup_count=3)
    # Emit ~50 events with large details to force rotation
    big_detail = {"payload": "x" * 200}
    for i in range(50):
        sink.emit("src", "kind", ts_ns=i, detail=big_detail)
    sink.close()

    files = list(tmp_path.glob("rot.log*"))
    # Expect: rot.log + at least one backup
    assert len(files) >= 2, f"expected rotation, got {files}"
    # Primary log exists
    assert log_path.exists()


def test_telemetry_sink_records_bbo_cross_rate(tmp_path: Path):
    sink = TelemetrySink(tmp_path / "tel.log")
    sink.emit("book", "bbo_update", ts_ns=1, detail={"crossed": False})
    sink.emit("book", "bbo_update", ts_ns=2, detail={"crossed": True})
    sink.emit("book", "bbo_update", ts_ns=3, detail={"crossed": False})
    sink.emit("book", "bbo_update", ts_ns=4, detail={"crossed": False})
    snap = sink.metrics_snapshot()
    # 1 crossed of 4 = 0.25
    assert snap["bbo_cross_rate"] == 0.25
    sink.close()


def test_telemetry_sink_records_nan_feature_rate(tmp_path: Path):
    sink = TelemetrySink(tmp_path / "tel.log")
    for i in range(10):
        sink.emit("feature_pipeline", "feature_frame", ts_ns=i,
                  detail={"has_nan": (i < 2)})
    snap = sink.metrics_snapshot()
    # 2/10 = 0.2
    assert snap["nan_feature_rate"] == 0.2
    sink.close()


def test_telemetry_sink_emit_never_raises_on_unjsonable(tmp_path: Path):
    sink = TelemetrySink(tmp_path / "tel.log")

    class _Weird:
        def __repr__(self):
            return "weird"
    # Will hit the default=str path
    sink.emit("a", "b", ts_ns=1, detail={"thing": _Weird()})
    assert sink.metrics_snapshot()["counters"]["a/b"] == 1
    sink.close()


def test_telemetry_log_is_ndjson(tmp_path: Path):
    log_path = tmp_path / "tel.log"
    sink = TelemetrySink(log_path)
    sink.emit("a", "b", ts_ns=1000, detail={"x": 1})
    sink.emit("a", "c", ts_ns=2000, detail={"y": 2})
    sink.close()
    lines = log_path.read_text().strip().split("\n")
    assert len(lines) == 2
    rec = json.loads(lines[0])
    assert rec["source"] == "a"
    assert rec["kind"] == "b"
    assert rec["ts_ns"] == 1000
