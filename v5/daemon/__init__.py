"""v5/daemon — production daemon module.

Brings chunks 1-6a together with I/O side effects:

    WireDaemon (WebSocket I/O)
        -> raw bytes -> ReplayHarness-equivalent pipeline (streaming mode)
        -> FeatureFrame stream -> DecisionPollLoop
        -> Router (with LgbmScorerAdapter)
        -> SafetyBrakeManager (forced-flat short-circuit)
        -> nt8_bridge (JSONL stub for Phase 0)
        + TelemetrySink (rotating log + counters)
        + StateSnapshot (periodic dump for restart recovery)

The daemon is the ONLY component with I/O side effects. Everything in
chunks 1-6a remains pure-functional.

Phase 0 deliverable: offline orchestrator (reads .pb.zst chunk files,
emits Router actions). Live WebSocket connection deferred to Phase 1.
"""
from v5.daemon.telemetry import TelemetrySink
from v5.daemon.scorer_adapter import LgbmScorerAdapter, build_router_config_from_thresholds
from v5.daemon.safety_brake import SafetyBrakeManager, SafetyBrakeConfig
from v5.daemon.state_snapshot import StateSnapshot
from v5.daemon.nt8_bridge import Nt8BridgeStub
from v5.daemon.orchestrator import Orchestrator, OrchestratorConfig
from v5.daemon.reconnect import ReconnectState

__all__ = [
    "TelemetrySink",
    "LgbmScorerAdapter",
    "build_router_config_from_thresholds",
    "SafetyBrakeManager",
    "SafetyBrakeConfig",
    "StateSnapshot",
    "Nt8BridgeStub",
    "Orchestrator",
    "OrchestratorConfig",
    "ReconnectState",
]
