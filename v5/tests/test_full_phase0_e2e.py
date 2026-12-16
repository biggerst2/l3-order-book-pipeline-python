"""Full Phase-0 end-to-end test on a real 5-14 chunk.

Validates the headline V4 phantom 29581 bug is structurally eliminated
by V5's per-batch atomic emission. The phantom was a price-ticks 29581
(=$X.XX) Add record that appeared in V4's batch-only output due to
sorted-parquet re-ordering. V5 should never emit it.

Phantom 29581 definition (per spec §15 + project context):
    `(action='A', side='A', price_ticks==29581, ts_event_ns > first_RESET_ts)`

This test:
  1. Replays the real chunk
  2. Finds the first ts_event_ns of any 'R' (clear/reset) record
  3. Asserts no 'A' / side='A' / price_ticks=29581 record exists after that ts
"""
import pytest
from pathlib import Path

from v5.validate import ReplayHarness


CHUNK_PATH = Path(
    "live_shadow/raw/rithmic/20260514/rithmic_NQM6_14-00.pb.zst"
)

# Per project notes: 29581 was the F32 phantom for the 5-14 / smooth5
# batch artifact. We test that V5 does not emit it post-RESET.
PHANTOM_PRICE_TICKS = 29581


@pytest.mark.skipif(not CHUNK_PATH.exists(), reason="real-data chunk absent")
def test_phantom_29581_is_not_emitted_post_reset():
    h = ReplayHarness(tick_size=0.25)
    result = h.replay_file(CHUNK_PATH)
    assert len(result.mbo_msgs) > 0

    # Find first reset (action 'R')
    first_reset_ts = None
    for m in result.mbo_msgs:
        if m.action == "R":
            first_reset_ts = m.ts_event_ns
            break

    if first_reset_ts is None:
        # No reset in this chunk — vacuous pass. Phantom only manifests
        # after a reset+rebuild cycle in the batch pipeline; without one
        # there's nothing to assert against.
        pytest.skip("no reset action in chunk — vacuous pass")

    phantoms = [
        m for m in result.mbo_msgs
        if m.action == "A" and m.side == "A"
        and m.price_ticks == PHANTOM_PRICE_TICKS
        and m.ts_event_ns > first_reset_ts
    ]
    assert not phantoms, (
        f"V5 emitted {len(phantoms)} phantom-29581 records post-reset; "
        f"first: {phantoms[0]!r}"
    )


@pytest.mark.skipif(not CHUNK_PATH.exists(), reason="real-data chunk absent")
def test_full_pipeline_emits_sane_counts():
    """Sanity gate: MboMsg + FeatureFrame counts non-trivial."""
    h = ReplayHarness(tick_size=0.25)
    r = h.replay_file(CHUNK_PATH)
    # Real 1-min chunk: expect >1000 MboMsgs
    assert len(r.mbo_msgs) > 1000
    # FeatureFrames: this is a 1-min chunk, so expect ~ 1-60 frames
    assert 1 <= len(r.feature_frames) <= 90
    # n_records_decoded includes telemetry-only tids
    assert r.n_records_decoded > 0
    # Telemetry breakdown sanity — at least one MBP_BUFFERED (tid 156)
    mbp = [t for t in r.telemetry if t.kind == "MBP_BUFFERED"]
    assert len(mbp) > 0


@pytest.mark.skipif(not CHUNK_PATH.exists(), reason="real-data chunk absent")
def test_feature_frames_have_valid_ofi():
    """OFI 6-term identity holds on every frame:
        ofi_1s == (arrive_bid - cancel_bid - fill_bid)
                - (arrive_ask - cancel_ask - fill_ask)
    """
    h = ReplayHarness(tick_size=0.25)
    r = h.replay_file(CHUNK_PATH)
    for f in r.feature_frames:
        formula = (f.arrive_bid - f.cancel_bid - f.fill_bid) \
                - (f.arrive_ask - f.cancel_ask - f.fill_ask)
        assert f.ofi_1s == formula, (
            f"ofi_1s identity failed: frame={f}, formula={formula}"
        )
