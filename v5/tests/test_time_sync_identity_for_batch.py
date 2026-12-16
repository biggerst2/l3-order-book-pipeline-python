"""TimeSync: zero offset (batch mode) round-trips."""
from __future__ import annotations

from v5.exec.time_sync import TimeSync


def test_default_offset_is_zero():
    ts = TimeSync()
    assert ts.offset_ns == 0
    assert ts.n_samples == 0


def test_identity_round_trip():
    ts = TimeSync()
    t = 1_700_000_000_000_000_000  # 2023ish, in ns
    assert ts.nt8_to_exchange(t) == t
    assert ts.exchange_to_nt8(t) == t


def test_round_trip_zero_offset_random_values():
    ts = TimeSync()
    for t in (0, 1, 999, 10**18, 2**60):
        assert ts.exchange_to_nt8(ts.nt8_to_exchange(t)) == t
