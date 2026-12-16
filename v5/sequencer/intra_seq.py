"""Deterministic intra-group sequence assignment.

Per spec §5 (Phantom prevention rules) and §14 (Determinism):

> Deterministic intra-group sequence. `intra_seq = parent_msg_seq*1024 +
> element_index`. No sort by priority.
>
> Order priority informational only. Reported but never affects event
> ordering or state.

Why 16384 stride?
  - Empirical Layer 0 finding: largest tid 160 batch in a 5-min mid-RTH
    sample was O(20) elements. BUT start-of-RTH bootstrap batches via
    116 snapshot can exceed 1024 elements (chunk 5 validate finding,
    2026-05-17). Bumped to 16384 to comfortably cover snapshot bursts.
  - parent_msg_seq * 16384: with int64 parent_msg_seq, parent can go to
    ~5.6e14 before overflow — vastly more than any session.
  - Power-of-two enables cheap bit-shift if ever moved to a hot kernel.
  - parent_msg_seq is monotonic counter assigned by AtomicBatcher per
    UpdateGroup, so this guarantees:
      * uniqueness  — distinct (parent_seq, idx) ⇒ distinct seq
      * monotonic   — later groups have strictly higher seq for any idx
      * dense within group — idx 0..N-1 maps to consecutive seqs

If a batch ever exceeds 16384 elements the translator must FATAL —
catching it here as `ValueError` rather than silently aliasing into the
next group's range. Followup: implement proper in-batch splitting in
translator if real-world batches push this limit.

History:
  - v0 (chunks 1-5): stride=1024, FATAL on start-of-RTH bootstrap batches
  - v1 (post chunk 5 hotfix, 2026-05-17): stride=16384
"""
from __future__ import annotations

INTRA_SEQ_STRIDE: int = 16384


def intra_seq(parent_msg_seq: int, element_index: int) -> int:
    """Compute deterministic int sequence for one element in a group.

    Raises ValueError if element_index >= INTRA_SEQ_STRIDE (would alias
    into next group's sequence range, breaking uniqueness).
    """
    if element_index < 0:
        raise ValueError(f"element_index must be non-negative, got {element_index}")
    if element_index >= INTRA_SEQ_STRIDE:
        raise ValueError(
            f"element_index {element_index} >= INTRA_SEQ_STRIDE {INTRA_SEQ_STRIDE} "
            f"— would alias into next group. Translator must split batch."
        )
    if parent_msg_seq < 0:
        raise ValueError(f"parent_msg_seq must be non-negative, got {parent_msg_seq}")
    return parent_msg_seq * INTRA_SEQ_STRIDE + element_index
