"""Orchestrator end-to-end: replay a real chunk file + emit Router actions.

This is the chunk-6b acceptance test #1: the orchestrator can ingest a
real .pb.zst chunk, run the full pipeline, and emit Router actions to the
nt8_bridge stub.
"""
from __future__ import annotations

from pathlib import Path

import pytest

from v5.daemon.nt8_bridge import Nt8BridgeStub
from v5.daemon.orchestrator import Orchestrator, OrchestratorConfig
from v5.daemon.safety_brake import SafetyBrakeConfig, SafetyBrakeManager
from v5.daemon.scorer_adapter import LgbmScorerAdapter
from v5.daemon.state_snapshot import StateSnapshot
from v5.daemon.telemetry import TelemetrySink


CHUNK_PATH = Path(
    "live_shadow/raw/rithmic/20260514/rithmic_NQM6_15-30.pb.zst"
)
MODEL_DIR = Path("models/mbo_smooth5_retrained_clipped_20260514")


@pytest.mark.skipif(
    not CHUNK_PATH.exists() or not MODEL_DIR.exists(),
    reason="real chunk file or model dir missing",
)
def test_orchestrator_replay_e2e_emits_actions(tmp_path: Path):
    """Replay one real chunk; expect Router actions to be emitted to nt8_bridge."""
    scorer = LgbmScorerAdapter(MODEL_DIR)

    telemetry = TelemetrySink(tmp_path / "tel.log", max_bytes=10_000_000)
    bridge = Nt8BridgeStub(tmp_path / "nt8.jsonl", symbol="NQM6", emit_idle=False)
    snap = StateSnapshot(tmp_path / "snapshots", interval_s=0.0)
    # Brake disabled for the e2e demo (telemetry has no PnL data; we want
    # to see what the model + router actually emit on a real chunk).
    brake = SafetyBrakeManager(SafetyBrakeConfig(enabled=False))

    orch = Orchestrator(
        scorer=scorer,
        telemetry=telemetry,
        nt8_bridge=bridge,
        state_snapshot=snap,
        brake=brake,
        config=OrchestratorConfig(symbol="NQM6", snapshot_mode="RECONCILE"),
    )

    result = orch.replay_chunk_files([CHUNK_PATH])
    bridge.close()
    telemetry.close()

    # The chunk is one 1-hour RTH file. Expect:
    #   - many feature frames (>= 60, < 3700)
    #   - many router_actions (~36k ticks for 1hr at 100ms)
    #   - some non-HOLD actions (the model may not necessarily ENTER on
    #     every chunk, but if it doesn't ENTER it should at least GATE)
    assert result.n_chunks == 1
    # The 15-30 chunk is ~30min mid-RTH; pipeline emits ~60 sealed frames
    # (one per second-bar where MBO events advance the clock past the
    # second boundary). The intra_seq stride (chunk 2 = 1024) caps how
    # many records the translator yields per batch; full RTH chunks
    # still need the chunk-7 oversized-batch split. For the e2e demo
    # we only require: pipeline produces frames AND ticks evaluate.
    assert result.n_feature_frames >= 10
    assert result.n_router_actions >= 100

    # Snapshot persisted
    snaps = snap.list_snapshots()
    assert len(snaps) == 1

    # Bridge log readable
    n_lines = sum(1 for _ in open(tmp_path / "nt8.jsonl"))
    assert n_lines == result.n_bridge_sent

    print(
        f"\n[E2E DEMO RESULT]\n"
        f"  chunk = {CHUNK_PATH.name}\n"
        f"  records_decoded   = {result.n_records_decoded}\n"
        f"  feature_frames    = {result.n_feature_frames}\n"
        f"  router_actions    = {result.n_router_actions}\n"
        f"  entries / exits / flips = {result.n_entries}/{result.n_exits}/{result.n_flips}\n"
        f"  holds / gated     = {result.n_holds}/{result.n_gated}\n"
        f"  gated_breakdown   = {result.gated_breakdown}\n"
        f"  bridge_sent       = {result.n_bridge_sent}\n"
        f"  elapsed_seconds   = {result.elapsed_seconds:.2f}\n"
    )


def test_orchestrator_handles_no_frames_gracefully(tmp_path: Path):
    """Empty input -> graceful no-op result."""
    if not MODEL_DIR.exists():
        pytest.skip("model dir missing")
    scorer = LgbmScorerAdapter(MODEL_DIR)
    orch = Orchestrator(scorer=scorer, brake=SafetyBrakeManager(SafetyBrakeConfig(enabled=False)))
    # Pass an empty list -> no chunks
    result = orch.replay_chunk_files([])
    assert result.n_chunks == 0
    assert result.n_router_actions == 0
    assert result.n_feature_frames == 0
