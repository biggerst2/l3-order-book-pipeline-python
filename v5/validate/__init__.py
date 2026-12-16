"""V5 validation module — chunk 5.

4-tier substrate validation harness per spec v2.1 §15 + Phase 0 deploy
gate per §14.

Public surface:
    ReplayHarness, ReplayResult, TelemetryRecord  — integration glue
    run_tier1(...)  → Tier1Report                 — event count parity
    run_tier2(...)  → Tier2Report                 — book state parity
    run_tier3(...)  → Tier3Report                 — feature parity
    run_determinism_gate(...) → DeterminismReport — Phase-0 GO/NO-GO

Tier 1/2/3 validators are PURE FUNCTIONS: (ReplayResult, ref_path) → Report.
Determinism gate is the Phase-0 deploy gate (chunk-boundary invariance).

Spec refs: §14 Determinism, §15 Validation strategy, §16.1 OFI gate
"""
from v5.validate.replay_harness import (  # noqa: F401
    ReplayHarness,
    ReplayResult,
    TelemetryRecord,
)
from v5.validate.tier1_events import run_tier1, Tier1Report  # noqa: F401
from v5.validate.tier2_state import run_tier2, Tier2Report  # noqa: F401
from v5.validate.tier3_features import run_tier3, Tier3Report  # noqa: F401
from v5.validate.determinism_gate import (  # noqa: F401
    run_determinism_gate,
    DeterminismReport,
)

__all__ = [
    "ReplayHarness",
    "ReplayResult",
    "TelemetryRecord",
    "run_tier1",
    "Tier1Report",
    "run_tier2",
    "Tier2Report",
    "run_tier3",
    "Tier3Report",
    "run_determinism_gate",
    "DeterminismReport",
]
