"""Load the real smooth5 model and score a FeatureFrame -> float."""
from __future__ import annotations

from pathlib import Path

import pytest

from v5.daemon.scorer_adapter import LgbmScorerAdapter
from v5.tests._exec_helpers import mk_frame


MODEL_DIR = Path("models/mbo_smooth5_retrained_clipped_20260514")


@pytest.mark.skipif(not MODEL_DIR.exists(), reason="production model dir missing")
def test_lgbm_scorer_adapter_loads_and_scores_one_frame():
    adapter = LgbmScorerAdapter(MODEL_DIR)
    assert adapter._n_features == 51
    assert "bid" in adapter.feature_names
    assert "ofi_300s" in adapter.feature_names

    frame = mk_frame(bid_ticks=80000, ask_ticks=80001, bid_size=15, ask_size=20)
    score = adapter.score(frame)
    assert isinstance(score, float)
    # Score is finite (sanity)
    assert score == score  # not NaN
    assert -1e6 < score < 1e6


@pytest.mark.skipif(not MODEL_DIR.exists(), reason="production model dir missing")
def test_lgbm_scorer_adapter_state_advances_across_frames():
    adapter = LgbmScorerAdapter(MODEL_DIR)
    # 10 frames in a row — state.frames should grow
    for i in range(10):
        frame = mk_frame(
            ts_event_ns=int(1e18) + i * 1_000_000_000,
            bid_ticks=80000 + i, ask_ticks=80001 + i,
            bid_size=10 + i, ask_size=10 + i,
        )
        adapter.score(frame)
    assert len(adapter._state.frames) == 10


@pytest.mark.skipif(not MODEL_DIR.exists(), reason="production model dir missing")
def test_lgbm_scorer_adapter_feature_dict_has_all_51_names():
    adapter = LgbmScorerAdapter(MODEL_DIR)
    frame = mk_frame()
    d = adapter.feature_dict(frame)
    assert set(d.keys()) == set(adapter.feature_names)
    assert len(d) == 51
