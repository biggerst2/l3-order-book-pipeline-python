"""Unit tests for v5.sequencer.timestamp_norm."""
from v5.sequencer.timestamp_norm import (
    ssboe_usecs_to_ns,
    source_ts_to_ns,
    NS_PER_S,
    NS_PER_US,
)


class TestSsboeUsecs:
    def test_zero_zero_is_epoch(self):
        assert ssboe_usecs_to_ns(0, 0) == 0

    def test_ssboe_only(self):
        # 1_700_000_000 seconds since epoch
        assert ssboe_usecs_to_ns(1_700_000_000, 0) == 1_700_000_000 * NS_PER_S

    def test_usecs_only(self):
        assert ssboe_usecs_to_ns(0, 12345) == 12345 * NS_PER_US

    def test_combined(self):
        assert ssboe_usecs_to_ns(100, 500_000) == 100 * NS_PER_S + 500_000 * NS_PER_US

    def test_returns_int(self):
        # No float contamination anywhere in the hot path
        assert isinstance(ssboe_usecs_to_ns(123, 456), int)


class TestSourceTs:
    def test_prefers_nsecs_over_usecs(self):
        """source_nsecs > 0 takes priority even if source_usecs also set
        (defense-in-depth; protocol guarantees mutual exclusivity)."""
        out = source_ts_to_ns(100, source_usecs=999, source_nsecs=12345)
        assert out == 100 * NS_PER_S + 12345
        # NOT 100*1e9 + 999_000 + 12345

    def test_falls_back_to_usecs_when_nsecs_zero(self):
        out = source_ts_to_ns(100, source_usecs=500, source_nsecs=0)
        assert out == 100 * NS_PER_S + 500 * NS_PER_US

    def test_no_subsecond_when_both_zero(self):
        assert source_ts_to_ns(100, 0, 0) == 100 * NS_PER_S

    def test_subsecond_ns_precision(self):
        """sub-second precision preserved exactly (no float roundoff)."""
        out = source_ts_to_ns(0, source_usecs=0, source_nsecs=987_654_321)
        assert out == 987_654_321

    def test_returns_int(self):
        out = source_ts_to_ns(123, 0, 456)
        assert isinstance(out, int)

    def test_realistic_matching_engine_ts(self):
        """Spot-check: 2026-05-14 14:00 UTC ish."""
        ssboe = 1_778_457_600
        nsecs = 123_456_789
        out = source_ts_to_ns(ssboe, source_nsecs=nsecs)
        assert out == ssboe * NS_PER_S + nsecs
        # And it's a plausible 2026-era nanosecond stamp:
        assert 1.7e18 < out < 1.9e18
