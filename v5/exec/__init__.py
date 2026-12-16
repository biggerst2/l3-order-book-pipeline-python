"""V5 exec module — chunk 6a Live-Batch Execution Equivalence Layer.

Spec: reports/v5_spec_v2_1.md Part 2 (§6-12).

Pure-functional core: deterministic given (features, t_ns, state) → action.
No model wiring here; consumers inject a `ScorerInterface`. Daemon wiring
lives in chunk 6b.

Components:
    - router_core: RouterState, RouterAction, evaluate()
    - decision_poll: DecisionPollLoop (batch + live), FeatureSourceBatch
    - fill_model: batch_fill (touch + linear impact)
    - time_sync: NT8 wall-clock <-> exchange matching-engine time
"""
from v5.exec.router_core import (
    Router,
    RouterAction,
    RouterConfig,
    RouterState,
    ScorerInterface,
)
from v5.exec.decision_poll import (
    DecisionPollLoop,
    FeatureSourceBatch,
    FeatureSourceLive,
)
from v5.exec.fill_model import (
    DEPTH_DECAY_CONTRACTS_DEFAULT,
    FillResult,
    batch_fill,
)
from v5.exec.time_sync import TimeSync

__all__ = [
    "Router",
    "RouterAction",
    "RouterConfig",
    "RouterState",
    "ScorerInterface",
    "DecisionPollLoop",
    "FeatureSourceBatch",
    "FeatureSourceLive",
    "DEPTH_DECAY_CONTRACTS_DEFAULT",
    "FillResult",
    "batch_fill",
    "TimeSync",
]
