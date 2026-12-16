"""TimeSync: calibration samples drift offset correctly via median."""
from __future__ import annotations

from v5.exec.time_sync import TimeSync


def test_single_sample_offset():
    ts = TimeSync()
    ts.calibrate(nt8_ns=1_000, exchange_ns=1_500)
    assert ts.offset_ns == 500
    assert ts.nt8_to_exchange(2_000) == 2_500
    assert ts.exchange_to_nt8(2_500) == 2_000


def test_median_resists_outlier():
    ts = TimeSync()
    # Three "good" samples around 100ns offset
    ts.calibrate(0, 100)
    ts.calibrate(0, 99)
    ts.calibrate(0, 101)
    # One wild outlier (e.g. clock-stepped sample)
    ts.calibrate(0, 1_000_000_000)
    # Median of [99, 100, 101, 1e9] = (100+101)//2 = 100
    assert ts.offset_ns == 100


def test_constructor_samples():
    ts = TimeSync(samples=[(0, 100), (10, 110), (20, 120)])
    assert ts.n_samples == 3
    assert ts.offset_ns == 100  # all three diffs = 100


def test_reset_clears_calibration():
    ts = TimeSync()
    ts.calibrate(0, 500)
    assert ts.offset_ns == 500
    ts.reset()
    assert ts.offset_ns == 0
    assert ts.n_samples == 0


def test_even_count_uses_midpoint_integer_floor():
    ts = TimeSync(samples=[(0, 100), (0, 200)])
    # median of [100, 200] = (100+200)//2 = 150
    assert ts.offset_ns == 150
