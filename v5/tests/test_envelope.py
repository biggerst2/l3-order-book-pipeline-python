"""Unit tests for v5.parser.envelope.

Two regimes:
  1. Synthetic: hand-craft a tiny RMBSTRM-wrapped stream with N records,
     verify exact (tid, payload, recv_ns) tuples come out; verify mid-
     stream restart re-consumes the second session header.
  2. Real: parse the 5-14 14:00 chunk from disk; verify event count
     > 1000 and that tid 160 dominates.
"""
import struct
import sys
from pathlib import Path

import pytest
import zstandard as zstd

_PROTO = Path("rithmic_api/0.89.0.0/samples/samples.py")
if str(_PROTO) not in sys.path:
    sys.path.insert(0, str(_PROTO))

from v5.parser.envelope import iter_envelope, STREAM_MAGIC, RECORD_MAGIC


# ---------------------------------------------------------------------------
# Synthetic stream builders
# ---------------------------------------------------------------------------
def _session_header(symbol: str = "NQM6", exchange: str = "CME",
                    start_ns: int = 0) -> bytes:
    hdr = bytearray()
    hdr += STREAM_MAGIC
    hdr += struct.pack("<H", 1)  # version
    sb = symbol.encode("ascii")
    eb = exchange.encode("ascii")
    hdr += bytes([len(sb)]) + sb
    hdr += bytes([len(eb)]) + eb
    hdr += struct.pack("<Q", start_ns)
    return bytes(hdr)


def _record(tid: int, payload: bytes, recv_ns: int = 0) -> bytes:
    return (
        RECORD_MAGIC
        + struct.pack("<Q", recv_ns)
        + struct.pack("<I", tid)
        + struct.pack("<I", len(payload))
        + payload
    )


# ---------------------------------------------------------------------------
# Synthetic tests
# ---------------------------------------------------------------------------
class TestEnvelopeSynthetic:
    def test_empty_blob(self):
        assert list(iter_envelope(b"")) == []

    def test_single_record(self):
        blob = _session_header() + _record(150, b"hello", recv_ns=42)
        events = list(iter_envelope(blob))
        assert events == [(150, b"hello", 42)]

    def test_multiple_records(self):
        blob = _session_header()
        for tid, pl, ns in [(150, b"A", 1), (160, b"BB", 2), (156, b"CCC", 3)]:
            blob += _record(tid, pl, recv_ns=ns)
        events = list(iter_envelope(blob))
        assert events == [
            (150, b"A", 1),
            (160, b"BB", 2),
            (156, b"CCC", 3),
        ]

    def test_zero_length_payload(self):
        blob = _session_header() + _record(161, b"", recv_ns=99)
        events = list(iter_envelope(blob))
        assert events == [(161, b"", 99)]

    def test_truncated_record_stops_iteration(self):
        """Half-written final record → iterator stops without raising."""
        good = _session_header() + _record(150, b"hello", recv_ns=1)
        truncated = good + RECORD_MAGIC + b"\x00\x00"  # 6 bytes < hdr size
        events = list(iter_envelope(truncated))
        assert events == [(150, b"hello", 1)]


class TestEnvelopeMidStreamRestart:
    def test_inline_restart_header(self):
        """Daemon-restart writes a second RMBSTRM in the middle of the file.
        Iterator must recognise + skip the new header and resume."""
        blob = (
            _session_header(start_ns=1)
            + _record(150, b"A", recv_ns=10)
            + _session_header(start_ns=2)
            + _record(160, b"BB", recv_ns=20)
        )
        events = list(iter_envelope(blob))
        assert events == [(150, b"A", 10), (160, b"BB", 20)]

    def test_multiple_restarts(self):
        blob = _session_header()
        blob += _record(151, b"X", recv_ns=1)
        blob += _session_header()
        blob += _record(151, b"Y", recv_ns=2)
        blob += _session_header()
        blob += _record(151, b"Z", recv_ns=3)
        events = list(iter_envelope(blob))
        assert events == [(151, b"X", 1), (151, b"Y", 2), (151, b"Z", 3)]


# ---------------------------------------------------------------------------
# Real-data smoke test
# ---------------------------------------------------------------------------
_REAL_CHUNK = Path("live_shadow/raw/rithmic/20260514/"
                   "rithmic_NQM6_14-00.pb.zst")


def _load_real_chunk_bytes() -> bytes:
    dctx = zstd.ZstdDecompressor()
    with _REAL_CHUNK.open("rb") as fh:
        with dctx.stream_reader(fh, read_across_frames=True) as sr:
            return sr.read()


@pytest.mark.skipif(not _REAL_CHUNK.exists(),
                    reason="5-14 chunk not present")
class TestEnvelopeReal:
    def test_event_count_above_threshold(self):
        """5-min RTH chunk should yield > 1000 events."""
        blob = _load_real_chunk_bytes()
        events = list(iter_envelope(blob))
        assert len(events) > 1000, f"got {len(events)} events"

    def test_tid_160_present_in_volume(self):
        """tid 160 should dominate per V5 spec — > 1000 in a 5-min chunk."""
        blob = _load_real_chunk_bytes()
        by_tid: dict[int, int] = {}
        for tid, _payload, _recv in iter_envelope(blob):
            by_tid[tid] = by_tid.get(tid, 0) + 1
        assert by_tid.get(160, 0) > 1000, f"tid 160 count: {by_tid.get(160)}"

    def test_tid_156_present(self):
        """tid 156 should also be present (>100 in a 5-min RTH chunk)."""
        blob = _load_real_chunk_bytes()
        n156 = sum(1 for tid, _, _ in iter_envelope(blob) if tid == 156)
        assert n156 > 100, f"tid 156 count: {n156}"

    def test_recv_ns_monotonic_non_decreasing(self):
        """Capture daemon writes recv_ns in monotonic order per stream."""
        blob = _load_real_chunk_bytes()
        prev = 0
        for _, _, recv in iter_envelope(blob):
            assert recv >= prev
            prev = recv
