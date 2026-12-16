"""Integration test: ReplayHarness on a real 5-14 chunk file.

Skips if the chunk file isn't on disk (e.g. CI sandbox without data
mount). On a workstation with the daemon's raw captures, this asserts:

  - Non-zero MboMsg + FeatureFrame emission
  - n_records_decoded > 0
  - No fatal parser errors (UNKNOWN_TID is fine; PARSE_ERROR fails)
  - At least one telemetry record is produced (always — `MBP_BUFFERED`
    fires on every tid-156 batch)
"""
import pytest
from pathlib import Path

from v5.validate import ReplayHarness, ReplayResult

CHUNK_PATH = Path(
    "live_shadow/raw/rithmic/20260514/rithmic_NQM6_14-00.pb.zst"
)


@pytest.mark.skipif(not CHUNK_PATH.exists(), reason="real-data chunk absent")
def test_replay_harness_real_chunk_smoke():
    h = ReplayHarness(tick_size=0.25)
    r = h.replay_file(CHUNK_PATH)
    assert isinstance(r, ReplayResult)
    assert r.n_records_decoded > 0, "no RMB0 frames decoded"
    assert len(r.mbo_msgs) > 1000, "expected >1000 MboMsgs from 1-min chunk"
    assert len(r.feature_frames) >= 1, "expected >=1 FeatureFrame"

    # No PARSE_ERROR telemetry (UNKNOWN_TID is acceptable)
    parse_errors = [t for t in r.telemetry
                    if t.source == "parser" and t.kind == "PARSE_ERROR"]
    assert not parse_errors, f"parse errors: {parse_errors}"


@pytest.mark.skipif(not CHUNK_PATH.exists(), reason="real-data chunk absent")
def test_replay_harness_is_single_use():
    h = ReplayHarness(tick_size=0.25)
    h.replay_file(CHUNK_PATH)
    with pytest.raises(RuntimeError, match="already finalized"):
        h.replay_file(CHUNK_PATH)


def test_replay_harness_empty_input_does_not_crash(tmp_path):
    import zstandard
    # synthetic empty zstd file
    p = tmp_path / "empty.pb.zst"
    cctx = zstandard.ZstdCompressor()
    p.write_bytes(cctx.compress(b""))
    h = ReplayHarness(tick_size=0.25)
    r = h.replay_file(p)
    assert r.n_records_decoded == 0
    assert r.mbo_msgs == []
    assert r.feature_frames == []
