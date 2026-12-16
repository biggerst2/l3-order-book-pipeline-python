"""ReplayHarness — end-to-end V5 substrate orchestrator.

Wires chunks 1-4 together:

    .pb.zst bytes
        → zstd decompress
        → iter_envelope     (chunk 1: parser/envelope.py)
        → dispatch_payload  (chunk 1: parser/proto_dispatch.py)
        → AtomicBatcher     (chunk 2: sequencer/atomic_batcher.py)
        → Translator+L3Book (chunk 2+3)
        → FeaturePipeline   (chunk 4)

Outputs streams of MboMsg + FeatureFrame (in-memory lists). No I/O
side-effects beyond reading the chunk file(s) and zstd decompression.

Determinism:
    - All state machines are reset on harness construction; nothing carries
      between harness instances.
    - The HARNESS itself carries state across multiple `feed_blob()` calls
      — the determinism gate uses this to feed the SAME bytes in multiple
      splittings and assert the same harness produces the same output.
    - No wall-clock anywhere. Time is whatever V5IRMsg.ts_*_ns carries.

BboSnapshot unified (chunk 6a tech-debt cleanup):
    Both translator and book modules now share a single `BboSnapshot` type
    defined in `v5/book/bbo_ring.py`, with field name `ts_event_ns`. The
    translator re-exports it from its `rithmic_to_dbn` module for backwards
    import compatibility. No adapter is needed; BboRing is wired directly
    into the Translator.

Snapshot bootstrap mode:
    `snapshot_mode='STRICT'` (default per spec v2.1 §3) or `'RECONCILE'`.

Multi-product:
    Phase 0 = one symbol per harness (NQM6/CME). Multi-symbol is chunk 6.
"""
from __future__ import annotations

import time
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Iterable, Optional

import zstandard

from v5.book import BboRing, L3Book
from v5.features.frame import FeatureFrame
from v5.features.pipeline import FeaturePipeline
from v5.parser import (
    TelemetryRecord as ParserTelemetryRecord,
    V5IRMsg,
    dispatch_payload,
    iter_envelope,
)
from v5.sequencer import AtomicBatcher, UpdateGroup
from v5.translator.mbo_msg import MboMsg
from v5.translator.rithmic_to_dbn import (
    Translator,
    TranslatorTelemetry,
)
from v5.translator.snapshot_reconciler import SnapshotMode

# Default Phase-0 product (spec §16, chunk-4 contract)
_DEFAULT_TICK_SIZE_NQ = 0.25


# ---------------------------------------------------------------------------
# Output types
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class TelemetryRecord:
    """Generic harness telemetry — superset of parser + sequencer + translator.

    `source`: 'parser' | 'sequencer' | 'translator'
    """
    source: str
    kind: str
    ts_ns: int
    detail: str = ""


@dataclass(frozen=True)
class ReplayResult:
    """End-to-end output of one finalized replay.

    mbo_msgs:
        Full MboMsg stream emitted by Translator, in causal order.
    feature_frames:
        Sealed per-second FeatureFrame stream (including end-of-stream flush).
    telemetry:
        Aggregated TelemetryRecord stream.
    n_records_decoded:
        Total RMB0 records pulled off the wire.
    n_telemetry_records:
        len(telemetry).
    final_book_snapshot:
        Sorted final L3Book state from the pipeline-side book.
    elapsed_seconds:
        Wall-clock (diagnostic only).
    """
    mbo_msgs: list[MboMsg]
    feature_frames: list[FeatureFrame]
    telemetry: list[TelemetryRecord]
    n_records_decoded: int
    n_telemetry_records: int
    final_book_snapshot: list[tuple]
    elapsed_seconds: float


# ---------------------------------------------------------------------------
# ReplayHarness
# ---------------------------------------------------------------------------
class ReplayHarness:
    """End-to-end V5 substrate orchestrator.

    Usage (one-shot):
        h = ReplayHarness(tick_size=0.25)
        result = h.replay_file(Path("rithmic_NQM6_14-00.pb.zst"))

    Usage (incremental, for determinism gate):
        h = ReplayHarness(tick_size=0.25)
        for piece_bytes in pieces:
            h.feed_blob(piece_bytes)
        result = h.finalize()

    Single-use: finalize() seals the harness; further feeds error.
    """

    def __init__(
        self,
        *,
        tick_size: float = _DEFAULT_TICK_SIZE_NQ,
        symbol: str = "NQM6",
        bbo_ring_window_ms: int = 50,
        snapshot_mode: str = "STRICT",
        mbo_msg_callback: Optional[Callable[[MboMsg], None]] = None,
        feature_frame_callback: Optional[Callable[[FeatureFrame], None]] = None,
        retain_in_lists: bool = True,
    ) -> None:
        """Construct the harness.

        Streaming mode (chunk 6a tech-debt fix):
            When both `mbo_msg_callback` AND `feature_frame_callback` are
            provided AND `retain_in_lists=False`, the harness will NOT
            accumulate the per-event MboMsg list or per-bar FeatureFrame
            list internally. Memory growth is then bounded by whatever the
            callback consumers hold.

            Default behavior (`retain_in_lists=True`) is unchanged: the
            harness keeps both lists in memory, and existing chunks-1-5
            tests continue to pass without modification.

            Callbacks (when provided) are ALWAYS invoked — independent of
            the retention flag — so a consumer can use them as a side-tap
            while still letting the harness retain. The `retain_in_lists`
            flag only controls in-process accumulation.
        """
        if tick_size <= 0:
            raise ValueError(f"tick_size must be > 0, got {tick_size}")
        self._tick_size = float(tick_size)
        self._symbol = symbol

        # Streaming-mode wiring
        self._mbo_callback: Optional[Callable[[MboMsg], None]] = mbo_msg_callback
        self._frame_callback: Optional[Callable[[FeatureFrame], None]] = (
            feature_frame_callback
        )
        # Retention rule: if caller asked retain=False but didn't supply
        # both callbacks, we still retain (no data loss). Streaming-only
        # mode requires BOTH callbacks set.
        self._retain_mbo: bool = (
            retain_in_lists or self._mbo_callback is None
        )
        self._retain_frames: bool = (
            retain_in_lists or self._frame_callback is None
        )

        # Chunk-3 components — direct-wired now that BboSnapshot is unified
        self._translator_book = L3Book()
        self._bbo_ring = BboRing(window_ms=bbo_ring_window_ms)

        # Chunk-4 components — feature pipeline owns its own book
        # (reconstructed purely from MboMsg stream, independent of
        # the translator's book).
        self._pipeline_book = L3Book()
        # v2.2.1: pass bbo_ring so FeaturePipeline._seal_frame sources BBO
        # from the authoritative translator_book snapshots (NOT from the
        # pipeline_book which drifts under snapshot reconciliation paths).
        self._pipeline = FeaturePipeline(
            symbol=symbol,
            book=self._pipeline_book,
            bbo_ring=self._bbo_ring,
        )

        # Telemetry collector
        self._telemetry: list[TelemetryRecord] = []

        def _on_translator_telemetry(t: TranslatorTelemetry) -> None:
            self._telemetry.append(TelemetryRecord(
                source="translator", kind=t.kind,
                ts_ns=t.ts_ns, detail=t.detail,
            ))

        self._translator = Translator(
            tick_size=self._tick_size,
            book=self._translator_book,
            bbo_ring=self._bbo_ring,
            snapshot_mode=_parse_snapshot_mode(snapshot_mode),
            telemetry_callback=_on_translator_telemetry,
        )

        # Sequencer state (chunk 2)
        self._batcher = AtomicBatcher()

        # Output streams
        self._mbo_msgs: list[MboMsg] = []
        self._feature_frames: list[FeatureFrame] = []

        # Bookkeeping
        self._n_records_decoded: int = 0
        self._t0: Optional[float] = None
        self._finalized: bool = False

    # ----- public API (one-shot convenience) -----
    def replay_file(self, chunk_path: Path) -> ReplayResult:
        """Replay one .pb.zst chunk file. Auto-finalizes."""
        return self.replay_files([chunk_path])

    def replay_files(self, chunk_paths: Iterable[Path]) -> ReplayResult:
        """Replay an ordered sequence of .pb.zst chunk files; auto-finalize."""
        if self._finalized:
            raise RuntimeError("ReplayHarness already finalized.")
        dctx = zstandard.ZstdDecompressor()
        for chunk_path in chunk_paths:
            chunk_path = Path(chunk_path)
            if not chunk_path.exists():
                raise FileNotFoundError(str(chunk_path))
            with open(chunk_path, "rb") as f:
                with dctx.stream_reader(f) as reader:
                    blob = reader.read()
            self.feed_blob(blob)
        return self.finalize()

    # ----- public API (incremental) -----
    def feed_blob(self, blob: bytes) -> None:
        """Process one decompressed bytes blob through parser+sequencer
        +translator+features.

        Caller is responsible for ensuring the blob is well-framed (starts
        with STREAM_MAGIC, contains complete RMB0 frames). The
        determinism gate uses `split_blob_on_frame_boundaries` to produce
        valid pieces; production use feeds whole-file blobs.
        """
        if self._finalized:
            raise RuntimeError("ReplayHarness already finalized.")
        if self._t0 is None:
            self._t0 = time.perf_counter()
        for tid, payload, recv_ns in iter_envelope(blob):
            self._n_records_decoded += 1
            ir_or_tel = dispatch_payload(tid, payload, recv_ns)
            if isinstance(ir_or_tel, ParserTelemetryRecord):
                self._telemetry.append(TelemetryRecord(
                    source="parser", kind=ir_or_tel.kind,
                    ts_ns=ir_or_tel.ts_recv_ns,
                    detail=f"tid={ir_or_tel.template_id} "
                           f"detail={ir_or_tel.detail}",
                ))
                continue
            for grp in self._batcher.process(ir_or_tel):
                self._handle_group(grp)

    def finalize(self) -> ReplayResult:
        """Seal the harness: flush sequencer batches + feature bar.

        Returns the final ReplayResult. Idempotent on second call only in
        the sense that it returns a fresh ReplayResult constructed from
        the same final state — re-finalize asserts no new state was added.
        """
        if self._finalized:
            raise RuntimeError("ReplayHarness already finalized.")
        self._finalized = True
        # Flush sequencer
        for grp in self._batcher.flush_all():
            self._handle_group(grp)
        # Flush feature pipeline
        tail_frame = self._pipeline.flush()
        if tail_frame is not None:
            if self._retain_frames:
                self._feature_frames.append(tail_frame)
            if self._frame_callback is not None:
                self._frame_callback(tail_frame)
        elapsed = (time.perf_counter() - self._t0) if self._t0 else 0.0
        return ReplayResult(
            mbo_msgs=self._mbo_msgs,
            feature_frames=self._feature_frames,
            telemetry=self._telemetry,
            n_records_decoded=self._n_records_decoded,
            n_telemetry_records=len(self._telemetry),
            final_book_snapshot=self._pipeline_book.snapshot_orders(),
            elapsed_seconds=elapsed,
        )

    # ----- internal -----
    def _handle_group(self, grp: UpdateGroup) -> None:
        """Translate one UpdateGroup → MboMsgs → FeaturePipeline."""
        # Sequencer warnings → telemetry
        for w in grp.warnings:
            self._telemetry.append(TelemetryRecord(
                source="sequencer", kind=w,
                ts_ns=grp.group_ts_event_ns,
                detail=f"tid={grp.template_id} "
                       f"sym={grp.symbol} n_members={len(grp.members)}",
            ))

        new_msgs = self._translator.translate(grp)

        # After each batch, snapshot the translator-book BBO into the
        # bbo_ring at the group's ts_event_ns. Per spec §16 v2.1.1 the
        # 160-reconstructed book is authoritative for OFI sign attribution.
        bb = self._translator_book.best_bid_ticks()
        ba = self._translator_book.best_ask_ticks()
        bb_size = 0
        ba_size = 0
        if bb is not None:
            top = self._translator_book.top_n_levels("B", 1)
            if top:
                bb_size = top[0][1]
        if ba is not None:
            top = self._translator_book.top_n_levels("A", 1)
            if top:
                ba_size = top[0][1]
        # v2.2.2 SECONDARY FIX: skip bbo_ring update when:
        #   (a) blackout is active (crossed book), OR
        #   (b) the snapshotted BBO is itself crossed (bb >= ba).
        # This prevents crossed translator-book state from poisoning
        # FeatureFrames. Spec §10: "features emit NaN/sentinel" during
        # blackout. Skipping the update leaves prior good snapshots in
        # the ring (until 50ms eviction); after that lookup returns None
        # and FeatureFrame.bid/ask_ticks emit None. Correct per spec.
        is_crossed = (bb is not None) and (ba is not None) and (bb >= ba)
        if self._translator.blackout.active or is_crossed:
            # Track this for downstream observability without writing.
            self._telemetry.append(TelemetryRecord(
                source="replay_harness",
                kind="BBO_RING_SKIP_BLACKOUT" if self._translator.blackout.active else "BBO_RING_SKIP_CROSSED",
                ts_ns=grp.group_ts_event_ns,
                detail=f"bb={bb} ba={ba}",
            ))
            return
        self._bbo_ring.update(
            ts_event_ns=grp.group_ts_event_ns,
            bid_ticks=bb, ask_ticks=ba,
            bid_size=bb_size, ask_size=ba_size,
        )

        for m in new_msgs:
            if self._retain_mbo:
                self._mbo_msgs.append(m)
            if self._mbo_callback is not None:
                self._mbo_callback(m)
            frame = self._pipeline.on_event(m)
            if frame is not None:
                if self._retain_frames:
                    self._feature_frames.append(frame)
                if self._frame_callback is not None:
                    self._frame_callback(frame)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def _parse_snapshot_mode(s: str) -> SnapshotMode:
    s = (s or "STRICT").upper()
    if s == "STRICT":
        return SnapshotMode.STRICT
    if s == "RECONCILE":
        return SnapshotMode.RECONCILE
    if s == "DEFER":
        return SnapshotMode.DEFER
    raise ValueError(f"snapshot_mode must be STRICT|RECONCILE|DEFER, got {s!r}")


def decompress_chunk_file(chunk_path: Path) -> bytes:
    """Convenience: load a .pb.zst chunk file as decompressed bytes."""
    dctx = zstandard.ZstdDecompressor()
    with open(chunk_path, "rb") as f:
        with dctx.stream_reader(f) as reader:
            return reader.read()


def split_blob_on_frame_boundaries(
    blob: bytes,
    n_pieces: int,
) -> list[bytes]:
    """Split a decompressed Rithmic blob into N pieces at RMB0 boundaries.

    Used by the determinism gate to feed a SINGLE ReplayHarness with the
    same bytes split N different ways. Each piece must be independently
    iter_envelope-consumable — i.e., must start with a STREAM_MAGIC
    session header.

    Piece 0 keeps the original session header. Pieces 1..N-1 get a
    synthesized session header re-prepended (same symbol/exchange/start_ns).

    NOTE: This is symmetric for parser purposes — the session header is
    metadata only; what the harness sees is the resulting RMB0 stream,
    which is byte-identical to the single-blob case.

    Returns a list of N (or fewer, if blob is too small) bytes objects.
    """
    import struct
    from v5.parser.envelope import RECORD_MAGIC, STREAM_MAGIC

    if n_pieces <= 1:
        return [bytes(blob)]

    n = len(blob)
    if n == 0:
        return [b""] * n_pieces

    if blob[:8] != STREAM_MAGIC:
        raise ValueError("blob does not start with STREAM_MAGIC")

    # Parse initial session header to find header_end
    off = 8 + 2  # magic + version
    sym_len = blob[off]; off += 1 + sym_len
    exch_len = blob[off]; off += 1 + exch_len
    off += 8  # start_ns
    header_end = off
    session_header = bytes(blob[:header_end])

    # Walk all frame start offsets (post-header)
    frame_starts: list[int] = []
    p = header_end
    while p + 4 <= n:
        magic4 = bytes(blob[p:p + 4])
        if magic4 == RECORD_MAGIC:
            frame_starts.append(p)
            if p + 4 + 16 > n:
                break
            recv_ns, tid, plen = struct.unpack_from("<QII", blob, p + 4)
            p = p + 4 + 16 + plen
            if p > n:
                break
        elif magic4 == STREAM_MAGIC[:4]:
            # Mid-stream restart — treat as a boundary
            if p + 8 > n or bytes(blob[p:p + 8]) != STREAM_MAGIC:
                break
            frame_starts.append(p)
            q = p + 10
            sl = blob[q]; q += 1 + sl
            el = blob[q]; q += 1 + el
            q += 8
            p = q
        else:
            break

    if not frame_starts:
        return [bytes(blob)]

    n_frames = len(frame_starts)
    actual_pieces = min(n_pieces, n_frames)

    # Compute split offsets: piece i starts at frame_starts[(i*n_frames)//actual_pieces]
    split_indices = [
        frame_starts[(i * n_frames) // actual_pieces]
        for i in range(actual_pieces)
    ]
    split_indices.append(n)

    pieces: list[bytes] = []
    for i in range(actual_pieces):
        s = split_indices[i]
        e = split_indices[i + 1]
        if i == 0:
            pieces.append(bytes(blob[:e]))
        else:
            pieces.append(session_header + bytes(blob[s:e]))
    return pieces
