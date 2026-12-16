"""V5 sequencer — atomic batching + intra-group sequencing + ts normalize.

Public surface:
    UpdateGroup              — sealed batch of one or more V5IRMsg
    AtomicBatcher            — per-(symbol,exchange) state machine
    intra_seq(parent, idx)   — deterministic intra-group sequence
    ssboe_usecs_to_ns(...)   — Rithmic ts → int64 ns epoch
    source_ts_to_ns(...)     — preferred matching-engine variant
"""

from .atomic_batcher import (  # noqa: F401
    AtomicBatcher,
    UpdateGroup,
    STALE_BATCH_TIMEOUT_NS,
)
from .intra_seq import intra_seq, INTRA_SEQ_STRIDE  # noqa: F401
from .timestamp_norm import (  # noqa: F401
    ssboe_usecs_to_ns,
    source_ts_to_ns,
)
