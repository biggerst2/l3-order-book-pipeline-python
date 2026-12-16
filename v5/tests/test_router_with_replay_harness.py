"""End-to-end smoke: ReplayHarness streaming → DecisionPollLoop → actions.

Uses a real RTH chunk to exercise the full pipeline. The scorer is
deliberately trivial (ofi-based) — we don't expect production-meaningful
trade counts, just verify the wiring produces a non-zero, reasonable
number of actions and no exceptions.
"""
from __future__ import annotations

from pathlib import Path

import pytest

from v5.exec.decision_poll import DecisionPollLoop, FeatureSourceBatch
from v5.exec.router_core import Router, RouterAction, RouterConfig
from v5.features.frame import FeatureFrame
from v5.validate.replay_harness import ReplayHarness


_FIXTURE = Path(
    "live_shadow/raw/rithmic/20260514/rithmic_NQM6_14-00.pb.zst"
)


class _OfiScorer:
    """Score = clipped OFI 1s — a trivial signal proxy for plumbing tests."""
    def score(self, features: FeatureFrame) -> float:
        return float(features.ofi_1s)


@pytest.mark.skipif(not _FIXTURE.exists(), reason=f"Need {_FIXTURE}")
def test_replay_harness_streams_to_decision_poll():
    # 1. Replay a chunk into a frame list (default retain mode)
    h = ReplayHarness(tick_size=0.25, symbol="NQM6")
    result = h.replay_file(_FIXTURE)
    assert len(result.feature_frames) > 0

    # 2. Wrap frames in a FeatureSourceBatch
    src = FeatureSourceBatch(result.feature_frames)

    # 3. Construct router with permissive thresholds
    cfg = RouterConfig(
        entry_threshold=50.0,
        exit_threshold=20.0,
        min_hold_ms=10_000,
        reentry_cooldown_ms=5_000,
        max_signal_age_ms=2_000,  # generous — 5min chunk
        warmup_bars=10,
    )
    router = Router(cfg, _OfiScorer())

    # 4. Run the poll loop across the chunk's time envelope.
    # NB: this 5-14 14-00 chunk seals exactly ONE FeatureFrame (the tail
    # flush). The MboMsg stream however is rich (>1000 events) so the
    # smoke test exercises the harness→poll→router wiring with a
    # synthetic 1-second poll window past the frame's ts.
    t_start = result.feature_frames[0].ts_event_ns
    t_end = t_start + 1_000_000_000  # +1s → 11 ticks

    actions: list[tuple[int, RouterAction]] = []
    loop = DecisionPollLoop(
        feature_source=src,
        router=router,
        callback=lambda t, a: actions.append((t, a)),
    )
    n_ticks = loop.run_batch(t_start, t_end)
    assert n_ticks == 11
    assert len(actions) == n_ticks

    # All action kinds are valid
    valid = {"ENTRY", "EXIT", "FLIP", "HOLD", "GATED"}
    for _, a in actions:
        assert a.kind in valid


@pytest.mark.skipif(not _FIXTURE.exists(), reason=f"Need {_FIXTURE}")
def test_replay_harness_streaming_mode_to_decision_poll():
    """Same end-to-end but with streaming-mode harness: frames go straight
    into FeatureSourceLive via the callback."""
    from v5.exec.decision_poll import FeatureSourceLive

    src = FeatureSourceLive()

    def on_frame(f):
        src.push(f)

    h = ReplayHarness(
        tick_size=0.25, symbol="NQM6",
        mbo_msg_callback=lambda m: None,
        feature_frame_callback=on_frame,
        retain_in_lists=False,
    )
    result = h.replay_file(_FIXTURE)
    assert len(result.feature_frames) == 0  # streaming: lists empty
    # FeatureSourceLive only keeps the latest, so we just verify it's set.
    latest = src.lookup(int(1e19))
    assert latest is not None
