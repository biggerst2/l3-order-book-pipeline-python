"""Synthetic Tier 1 tests — gate fires correctly on contrived inputs.

We hand-construct a `ReplayResult` and a *fake* dbn loader so the test
doesn't need real Databento data on disk.
"""
import math
from dataclasses import replace
from unittest.mock import patch

import pytest

from v5.translator.mbo_msg import MboMsg
from v5.validate.replay_harness import ReplayResult
from v5.validate.tier1_events import (
    ACTION_TOLERANCE,
    PEARSON_GATE,
    Tier1Report,
    _pearson,
    run_tier1,
)


# 2026-05-14 13:35:00 UTC — within RTH (13:30-20:00 UTC) and past boot skip
RTH_BASE_NS = 1778765700 * 1_000_000_000


def _mk_mbo(action: str, ts_offset_s: float) -> MboMsg:
    return MboMsg(
        action=action, side="B", order_id=1, price_ticks=1000, size=1,
        ts_event_ns=int(RTH_BASE_NS + ts_offset_s * 1_000_000_000),
        ts_recv_ns=int(RTH_BASE_NS + ts_offset_s * 1_000_000_000),
        intra_seq=0, flags=0,
    )


def _mk_result(msgs):
    return ReplayResult(
        mbo_msgs=msgs, feature_frames=[], telemetry=[],
        n_records_decoded=len(msgs), n_telemetry_records=0,
        final_book_snapshot=[], elapsed_seconds=0.0,
    )


def test_pearson_perfect_correlation():
    xs = [1.0, 2.0, 3.0, 4.0]
    ys = [2.0, 4.0, 6.0, 8.0]
    assert abs(_pearson(xs, ys) - 1.0) < 1e-9


def test_pearson_anticorrelation():
    xs = [1.0, 2.0, 3.0, 4.0]
    ys = [4.0, 3.0, 2.0, 1.0]
    assert abs(_pearson(xs, ys) - (-1.0)) < 1e-9


def test_pearson_zero_variance_returns_nan():
    xs = [1.0, 1.0, 1.0]
    ys = [2.0, 3.0, 4.0]
    p = _pearson(xs, ys)
    assert p != p  # nan


def test_run_tier1_perfect_match_passes():
    # Spread events over 11 minutes so that, after the 5-min boot skip
    # from the FIRST in-RTH event, we still have plenty of seconds with
    # variable counts for a non-degenerate per-second Pearson.
    msgs = []
    for i in range(1000):
        action = "AT"[i % 2]  # alternate A and T
        # Spread over 660 seconds (11 min), starting at t=0 relative to base
        ts_off = i * 0.66
        msgs.append(_mk_mbo(action, ts_off))
    result = _mk_result(msgs)

    # Compute expected counts AFTER the 5-min boot skip
    from v5.validate.tier1_events import (
        BOOT_SKIP_SECONDS,
        _v5_action_counts,
        _v5_per_second_counts,
    )
    expected_counts = _v5_action_counts(result)
    rate = _v5_per_second_counts(result)
    # Sanity: we must have non-trivial post-boot-skip counts
    assert sum(expected_counts.values()) > 100

    with patch("v5.validate.tier1_events._load_dbn_action_counts_and_rate",
               return_value=(expected_counts, rate)):
        report = run_tier1(result, dbn_path="dummy")

    assert report.gate_pass, f"expected pass, failures={report.failures}"
    assert abs(report.ratios["A"] - 1.0) < 1e-9
    assert abs(report.ratios["T"] - 1.0) < 1e-9
    assert report.per_second_pearson == pytest.approx(1.0, abs=1e-9)


def test_run_tier1_action_ratio_failure():
    # V5: 500 A events; DBN: 100 A events → ratio 5.0 → fail
    msgs = []
    for i in range(500):
        ts_off = i * 1.5   # spread over 750s = 12.5 min so past boot skip
        msgs.append(_mk_mbo("A", ts_off))
    result = _mk_result(msgs)

    from v5.validate.tier1_events import _v5_action_counts, _v5_per_second_counts
    actual_v5 = _v5_action_counts(result)
    fake_dbn_counts = {"A": max(1, int(actual_v5.get("A", 0) / 5))}
    fake_rate = _v5_per_second_counts(result)

    with patch("v5.validate.tier1_events._load_dbn_action_counts_and_rate",
               return_value=(fake_dbn_counts, fake_rate)):
        report = run_tier1(result, dbn_path="dummy")

    assert not report.gate_pass
    assert any("action A" in f and "ratio" in f for f in report.failures)


def test_run_tier1_pearson_failure():
    # 600 V5 events spread over 600s (1/s). DBN rate is anti-correlated.
    msgs = []
    for i in range(600):
        ts_off = i
        msgs.append(_mk_mbo("A", ts_off))
    result = _mk_result(msgs)

    from v5.validate.tier1_events import _v5_action_counts, _v5_per_second_counts
    actual_v5 = _v5_action_counts(result)
    fake_dbn_counts = dict(actual_v5)  # so action ratios pass
    fake_rate_v5 = _v5_per_second_counts(result)
    # Build noise/uncorrelated rate at same seconds
    fake_rate = {s: ((i * 37 + 11) % 7)
                 for i, s in enumerate(sorted(fake_rate_v5.keys()))}

    with patch("v5.validate.tier1_events._load_dbn_action_counts_and_rate",
               return_value=(fake_dbn_counts, fake_rate)):
        report = run_tier1(result, dbn_path="dummy")

    # Pearson should be low (V5 is constant 1/s → variance zero → nan)
    p = report.per_second_pearson
    assert p < PEARSON_GATE or p != p


def test_run_tier1_excludes_non_rth():
    # All events outside RTH → action counts all zero (treated as 0/0 = 1.0 ratio)
    pre_rth_ns = 1778750400 * 1_000_000_000  # 11:20 UTC
    msgs = [MboMsg(
        action="A", side="B", order_id=1, price_ticks=1000, size=1,
        ts_event_ns=pre_rth_ns + i * 1_000_000_000,
        ts_recv_ns=pre_rth_ns + i * 1_000_000_000,
        intra_seq=0, flags=0) for i in range(100)]
    result = _mk_result(msgs)

    # DBN also empty → ratios all 1.0, but pearson nan → fail on pearson gate
    with patch("v5.validate.tier1_events._load_dbn_action_counts_and_rate",
               return_value=({}, {})):
        report = run_tier1(result, dbn_path="dummy")

    # No in-RTH events on V5 → all counts zero → ratios all 1.0
    assert report.v5_action_counts == {}
    assert report.dbn_action_counts == {}
    # Pearson nan → failure
    assert not report.gate_pass
