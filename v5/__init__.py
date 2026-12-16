"""V5 substrate translation pipeline (Phase 0 — parser+sequencer chunk).

Module structure (per spec v2.1 §1):
    parser/      — protobuf dispatch + WS envelope decode  (THIS CHUNK)
    sequencer/   — 156/160+161 atomic batching, intra-seq, ts normalize (THIS CHUNK)
    translator/  — Rithmic → Databento MBO substrate (next chunk)
    book/        — per-symbol L3 book, BBO ring, invariants (next chunk)
    features/    — OFI + Path-C feature pipeline (next chunk)
    exec/        — shared 100ms decision-poll, router, fill model (next chunk)
    validate/    — 4-tier validation harness (next chunk)
    daemon/      — reconnect, snapshot bootstrap, telemetry (next chunk)

This package vendors no I/O or wall-clock; all components are deterministic
and pure-functional except the sequencer state machine.
"""

__version__ = "0.0.1-phase0-chunk1"
