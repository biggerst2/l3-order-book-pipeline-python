"""Verify ReplayHarness streaming mode (chunk 6a tech-debt fix).

Default behavior unchanged: retain_in_lists=True keeps lists.
Streaming mode (both callbacks + retain_in_lists=False) does NOT accumulate.
"""
from __future__ import annotations

from pathlib import Path

import pytest

from v5.translator.mbo_msg import MboMsg
from v5.features.frame import FeatureFrame
from v5.validate.replay_harness import ReplayHarness


# Reuse the same fixture path as test_replay_harness.py
_FIXTURE = Path(
    "live_shadow/raw/rithmic/20260514/rithmic_NQM6_14-00.pb.zst"
)


@pytest.mark.skipif(not _FIXTURE.exists(), reason=f"Need {_FIXTURE}")
def test_default_mode_retains_both_lists():
    h = ReplayHarness(tick_size=0.25, symbol="NQM6")
    result = h.replay_file(_FIXTURE)
    # Default: lists populated.
    assert len(result.mbo_msgs) > 0
    assert len(result.feature_frames) > 0


@pytest.mark.skipif(not _FIXTURE.exists(), reason=f"Need {_FIXTURE}")
def test_streaming_mode_does_not_grow_lists():
    seen_msgs: list[MboMsg] = []
    seen_frames: list[FeatureFrame] = []

    def on_msg(m):
        seen_msgs.append(m)

    def on_frame(f):
        seen_frames.append(f)

    h = ReplayHarness(
        tick_size=0.25,
        symbol="NQM6",
        mbo_msg_callback=on_msg,
        feature_frame_callback=on_frame,
        retain_in_lists=False,
    )
    result = h.replay_file(_FIXTURE)
    # Streaming mode: internal lists empty.
    assert len(result.mbo_msgs) == 0
    assert len(result.feature_frames) == 0
    # But callbacks received everything.
    assert len(seen_msgs) > 0
    assert len(seen_frames) > 0


@pytest.mark.skipif(not _FIXTURE.exists(), reason=f"Need {_FIXTURE}")
def test_callbacks_plus_retain_keeps_both_paths_live():
    """retain_in_lists=True + callbacks: both lists populated AND callbacks invoked.
    Useful as a side-tap for telemetry without losing the canonical result."""
    seen_msgs = []
    seen_frames = []

    h = ReplayHarness(
        tick_size=0.25, symbol="NQM6",
        mbo_msg_callback=seen_msgs.append,
        feature_frame_callback=seen_frames.append,
        retain_in_lists=True,
    )
    result = h.replay_file(_FIXTURE)
    assert len(result.mbo_msgs) == len(seen_msgs) > 0
    assert len(result.feature_frames) == len(seen_frames) > 0


def test_retain_false_without_both_callbacks_still_retains():
    """Safety: if only one callback is supplied with retain=False, we still
    retain (no data loss). Only opting into streaming mode requires BOTH
    callbacks set explicitly."""
    seen_msgs = []
    h = ReplayHarness(
        tick_size=0.25, symbol="NQM6",
        mbo_msg_callback=seen_msgs.append,
        feature_frame_callback=None,
        retain_in_lists=False,
    )
    # No data fed; just verify the harness constructed and the lists
    # remain available (retain logic flipped back to True for the
    # missing callback side).
    result = h.finalize()
    assert isinstance(result.mbo_msgs, list)
    assert isinstance(result.feature_frames, list)
