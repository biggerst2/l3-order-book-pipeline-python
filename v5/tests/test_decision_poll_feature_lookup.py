"""DecisionPollLoop feature lookup — most-recent frame with ts <= t."""
from __future__ import annotations

from v5.exec.decision_poll import FeatureSourceBatch
from v5.tests._exec_helpers import mk_frame


def test_lookup_returns_most_recent_le():
    frames = [
        mk_frame(ts_event_ns=1_000_000_000),
        mk_frame(ts_event_ns=2_000_000_000),
        mk_frame(ts_event_ns=3_000_000_000),
    ]
    src = FeatureSourceBatch(frames)
    # Exact match returns that frame
    assert src.lookup(2_000_000_000).ts_event_ns == 2_000_000_000
    # Between: returns the older
    assert src.lookup(2_500_000_000).ts_event_ns == 2_000_000_000
    # Earlier than all: None
    assert src.lookup(500_000_000) is None
    # Later than all: returns last
    assert src.lookup(10_000_000_000).ts_event_ns == 3_000_000_000


def test_lookup_empty_source_returns_none():
    src = FeatureSourceBatch([])
    assert src.lookup(1_000_000_000) is None


def test_sort_check_raises_on_unsorted():
    import pytest
    frames = [
        mk_frame(ts_event_ns=2_000_000_000),
        mk_frame(ts_event_ns=1_000_000_000),
    ]
    with pytest.raises(ValueError):
        FeatureSourceBatch(frames, check_sorted=True)
