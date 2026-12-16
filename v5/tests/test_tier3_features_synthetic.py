"""Synthetic Tier 3 tests — feature parity gates fire correctly."""
import math

import pytest

from v5.features.frame import FeatureFrame
from v5.validate.replay_harness import ReplayResult
from v5.validate.tier3_features import (
    OFI_PEARSON_GATE,
    OFI_SIGN_AGREEMENT_GATE,
    PER_FEATURE_PEARSON_GATE,
    _pearson_series,
    _sign_agreement,
    run_tier3,
)


RTH_BASE_NS = 1778765700 * 1_000_000_000  # 2026-05-14 13:35:00 UTC
TICK = 0.25


def _mk_frame(ts_offset_s, *, bid_ticks=4000, ask_ticks=4002,
              ofi=0, trade_vol=10, buy=5, sell=5,
              bid_size=10, ask_size=10, trade_count=1, spread_ticks=None,
              arrive_bid=0, arrive_ask=0, cancel_bid=0, cancel_ask=0):
    sp = spread_ticks if spread_ticks is not None else (ask_ticks - bid_ticks)
    return FeatureFrame(
        ts_event_ns=int(RTH_BASE_NS + ts_offset_s * 1_000_000_000),
        symbol="NQM6",
        bid_ticks=bid_ticks, ask_ticks=ask_ticks,
        bid_size=bid_size, ask_size=ask_size,
        mid_ticks=(bid_ticks + ask_ticks) / 2.0,
        quoted_spread_ticks=sp,
        book_imbalance=0.0,
        arrive_bid=arrive_bid, cancel_bid=cancel_bid, fill_bid=0,
        arrive_ask=arrive_ask, cancel_ask=cancel_ask, fill_ask=0,
        ofi_1s=ofi,
        trade_count=trade_count, trade_volume=trade_vol,
        buy_volume=buy, sell_volume=sell,
        trade_delta=buy - sell,
        open_ticks=ask_ticks, high_ticks=ask_ticks,
        low_ticks=ask_ticks, close_ticks=ask_ticks,
        in_blackout=False, n_events=5,
    )


def _mk_result(frames):
    return ReplayResult(
        mbo_msgs=[], feature_frames=frames, telemetry=[],
        n_records_decoded=0, n_telemetry_records=0,
        final_book_snapshot=[], elapsed_seconds=0.0,
    )


def test_pearson_series_perfect():
    p = _pearson_series([1, 2, 3, 4], [2, 4, 6, 8])
    assert abs(p - 1.0) < 1e-9


def test_pearson_series_skips_nan():
    p = _pearson_series([1, float("nan"), 3, 4], [2, 99, 6, 8])
    assert abs(p - 1.0) < 1e-9


def test_sign_agreement_perfect():
    assert _sign_agreement([1, -1, 2, -3], [1, -1, 2, -3]) == 1.0


def test_sign_agreement_half():
    # 2 of 4 agree
    assert _sign_agreement([1, -1, 1, -1], [1, 1, -1, -1]) == 0.5


def test_sign_agreement_zeros_count_as_agreement():
    assert _sign_agreement([0, 0], [0, 0]) == 1.0


def test_run_tier3_perfect_match(tmp_path):
    """Identical V5 + reference parquet → all features pass."""
    import pandas as pd
    # Vary every column so per-feature Pearson is well-defined (non-zero variance)
    frames = [_mk_frame(
        6 * 60 + i,
        bid_ticks=4000 + i,
        ask_ticks=4002 + i,
        spread_ticks=2 + (i % 3),
        ofi=(i - 50),
        trade_vol=10 + i,
        buy=5 + i,
        sell=5 + (i // 2),
        bid_size=10 + i,
        ask_size=10 + (i // 2),
        trade_count=1 + (i % 7),
        arrive_bid=i,
        arrive_ask=i + 1,
        cancel_bid=i + 2,
        cancel_ask=i + 3,
    ) for i in range(100)]
    result = _mk_result(frames)

    # Write a fake reference parquet matching the v5 features
    rows = []
    for f in frames:
        rows.append({
            "bucket_ts": pd.to_datetime(f.ts_event_ns, unit="ns", utc=True),
            "bid": f.bid_ticks * TICK,
            "ask": f.ask_ticks * TICK,
            "mid": f.mid_ticks * TICK,
            "spread": f.quoted_spread_ticks * TICK,
            "bid_size": f.bid_size,
            "ask_size": f.ask_size,
            "trade_count": f.trade_count,
            "trade_volume": f.trade_volume,
            "buy_volume": f.buy_volume,
            "sell_volume": f.sell_volume,
            "delta": f.trade_delta,
            "open": f.open_ticks * TICK,
            "high": f.high_ticks * TICK,
            "low": f.low_ticks * TICK,
            "close": f.close_ticks * TICK,
        })
    ref_df = pd.DataFrame(rows).set_index("bucket_ts")
    ref_path = tmp_path / "ref.parquet"
    ref_df.to_parquet(ref_path)

    # OFI parquet (separate)
    ofi_rows = []
    for f in frames:
        ofi_rows.append({
            "bucket_ts": pd.to_datetime(f.ts_event_ns, unit="ns", utc=True),
            "ofi_1s": f.ofi_1s,
            "arrive_bid": f.arrive_bid,
            "arrive_ask": f.arrive_ask,
            "cancel_bid": f.cancel_bid,
            "cancel_ask": f.cancel_ask,
        })
    ofi_df = pd.DataFrame(ofi_rows).set_index("bucket_ts")
    ofi_path = tmp_path / "ofi.parquet"
    ofi_df.to_parquet(ofi_path)

    report = run_tier3(result, ref_path, dbo_features_path=ofi_path, tick_size=TICK)

    # OFI Pearson should be ~1.0
    assert report.ofi_pearson == pytest.approx(1.0, abs=1e-9)
    assert report.ofi_sign_agreement == pytest.approx(1.0, abs=1e-9)
    # All present features should pass
    assert report.gate_pass, f"failures: {report.failures}"


def test_run_tier3_ofi_anticorrelation_fails(tmp_path):
    """V5 OFI = -1 * ref OFI → Pearson -1 → fail OFI gate."""
    import pandas as pd
    frames = [_mk_frame(6 * 60 + i, ofi=i - 50) for i in range(100)]
    result = _mk_result(frames)

    rows = []
    ofi_rows = []
    for f in frames:
        bt = pd.to_datetime(f.ts_event_ns, unit="ns", utc=True)
        rows.append({"bucket_ts": bt, "bid": f.bid_ticks * TICK,
                     "ask": f.ask_ticks * TICK})
        ofi_rows.append({"bucket_ts": bt, "ofi_1s": -f.ofi_1s})

    pd.DataFrame(rows).set_index("bucket_ts").to_parquet(tmp_path / "ref.parquet")
    pd.DataFrame(ofi_rows).set_index("bucket_ts").to_parquet(tmp_path / "ofi.parquet")

    report = run_tier3(
        result, tmp_path / "ref.parquet",
        dbo_features_path=tmp_path / "ofi.parquet",
        tick_size=TICK,
    )

    assert not report.gate_pass
    assert any("ofi_1s" in f for f in report.failures)
