"""orchestrator — top-level wiring of the V5 daemon stack.

Brings together:
    - ReplayHarness (streaming mode) for parser+sequencer+translator+features
    - FeatureSourceLive  (pushed-into by ReplayHarness frame callback)
    - Router + RouterState + DecisionPollLoop
    - LgbmScorerAdapter (real model)
    - SafetyBrakeManager
    - TelemetrySink
    - StateSnapshot
    - Nt8BridgeStub (Phase 0 stub; Phase 1 = real TCP)

Two modes:
    OFFLINE (Phase 0 - chunk 6b deliverable):
        replay_chunk_files(...) ingests one or more .pb.zst chunk files,
        synthesizes 100ms-cadence poll ticks from the file's [t_start,t_end]
        envelope, and emits Router actions to nt8_bridge. End-to-end.

    LIVE (Phase 1 - deferred):
        Wires WireDaemon's on_frame callback into the same pipeline; the
        100ms DecisionPollLoop runs on wall-clock. Same Router/Scorer/Brake
        downstream — bit-equivalent to OFFLINE given identical inputs.

Multi-symbol: instantiate one Orchestrator per (symbol, exchange). Phase 1
adds a multi-symbol container that shares the TelemetrySink.
"""
from __future__ import annotations

import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Iterable, Optional

from v5.daemon.nt8_bridge import Nt8BridgeStub
from v5.daemon.safety_brake import SafetyBrakeConfig, SafetyBrakeManager
from v5.daemon.scorer_adapter import LgbmScorerAdapter
from v5.daemon.state_snapshot import StateSnapshot
from v5.daemon.telemetry import NullTelemetrySink, TelemetrySink
from v5.exec.decision_poll import DecisionPollLoop, FeatureSourceLive
from v5.exec.router_core import Router, RouterAction, RouterConfig, RouterState
from v5.features.frame import FeatureFrame
from v5.validate.replay_harness import ReplayHarness


@dataclass
class OrchestratorConfig:
    """Daemon-wide config — chunk 6b deliverable."""
    symbol: str = "NQM6"
    tick_size: float = 0.25
    snapshot_mode: str = "RECONCILE"
    poll_interval_ns: int = 100_000_000  # 100ms
    brake: SafetyBrakeConfig = field(default_factory=SafetyBrakeConfig)
    state_snapshot_interval_s: float = 60.0
    # When True, every Router action (including HOLD/GATED) is sent to nt8_bridge
    emit_idle_to_bridge: bool = False


@dataclass
class OrchestratorResult:
    """Output of one offline replay run."""
    n_chunks: int
    n_records_decoded: int
    n_feature_frames: int
    n_router_actions: int
    n_entries: int
    n_exits: int
    n_flips: int
    n_holds: int
    n_gated: int
    gated_breakdown: dict
    n_bridge_sent: int
    n_brake_fired: int
    elapsed_seconds: float


class Orchestrator:
    """Top-level coordinator. Phase 0: offline replay only."""

    def __init__(
        self,
        *,
        scorer: LgbmScorerAdapter,
        router_config: Optional[RouterConfig] = None,
        nt8_bridge: Optional[Nt8BridgeStub] = None,
        telemetry: Optional[TelemetrySink] = None,
        state_snapshot: Optional[StateSnapshot] = None,
        brake: Optional[SafetyBrakeManager] = None,
        config: Optional[OrchestratorConfig] = None,
    ):
        self.config = config or OrchestratorConfig()
        self.scorer = scorer
        self.router_config = router_config or scorer.build_router_config()
        self.telemetry = telemetry or NullTelemetrySink()
        self.nt8_bridge = nt8_bridge
        self.state_snapshot = state_snapshot
        self.brake = brake or SafetyBrakeManager(self.config.brake)

        self._router = Router(self.router_config, self.scorer)
        self._router_state = RouterState()
        self._feature_source = FeatureSourceLive()
        self._n_actions = 0
        self._n_entries = 0
        self._n_exits = 0
        self._n_flips = 0
        self._n_holds = 0
        self._n_gated = 0
        self._gated_breakdown: dict[str, int] = {}
        self._n_bridge_sent = 0

    # ------------------------------------------------------------------
    @property
    def router_state(self) -> RouterState:
        return self._router_state

    # ------------------------------------------------------------------
    def replay_chunk_files(
        self,
        chunk_paths: Iterable[Path],
        *,
        action_callback: Optional[Callable[[int, RouterAction], None]] = None,
    ) -> OrchestratorResult:
        """End-to-end OFFLINE replay.

        Workflow:
            For each chunk path:
                ReplayHarness.replay_file(...) -> FeatureFrames (collected)
            Build FeatureSourceBatch from all frames.
            Run DecisionPollLoop over the union of all chunks' time envelopes.
            For each action: route -> brake -> nt8_bridge -> telemetry.
        """
        from v5.exec.decision_poll import FeatureSourceBatch

        t0 = time.perf_counter()
        chunk_paths = list(chunk_paths)
        all_frames: list[FeatureFrame] = []
        n_records = 0

        for path in chunk_paths:
            harness = ReplayHarness(
                tick_size=self.config.tick_size,
                symbol=self.config.symbol,
                snapshot_mode=self.config.snapshot_mode,
            )
            result = harness.replay_file(Path(path))
            all_frames.extend(result.feature_frames)
            n_records += result.n_records_decoded
            # Emit per-chunk telemetry summary
            self.telemetry.emit(
                "orchestrator", "chunk_replayed",
                ts_ns=time.time_ns(),
                detail={
                    "path": str(path),
                    "n_records": result.n_records_decoded,
                    "n_feature_frames": len(result.feature_frames),
                    "n_telemetry": result.n_telemetry_records,
                },
            )

        # Telemetry of NaN-feature rate (best-effort for snapshot metrics)
        for f in all_frames:
            has_nan = (
                f.bid_ticks is None or f.ask_ticks is None
                or f.mid_ticks is None
            )
            self.telemetry.emit(
                "feature_pipeline", "feature_frame",
                ts_ns=f.ts_event_ns,
                detail={"has_nan": has_nan},
            )

        if not all_frames:
            # Nothing to do
            return OrchestratorResult(
                n_chunks=len(chunk_paths), n_records_decoded=n_records,
                n_feature_frames=0, n_router_actions=0,
                n_entries=0, n_exits=0, n_flips=0, n_holds=0, n_gated=0,
                gated_breakdown={}, n_bridge_sent=0, n_brake_fired=0,
                elapsed_seconds=time.perf_counter() - t0,
            )

        # Build batch feature source over collected frames
        source_batch = FeatureSourceBatch(all_frames, check_sorted=False)

        # Time envelope from frames
        t_start_ns = all_frames[0].ts_event_ns
        t_end_ns = all_frames[-1].ts_event_ns

        def _on_tick(t_ns: int, action: RouterAction) -> None:
            self._handle_action(t_ns, action, action_callback)

        loop = DecisionPollLoop(
            feature_source=source_batch,
            router=self._router,
            callback=_on_tick,
            poll_interval_ns=self.config.poll_interval_ns,
            state=self._router_state,
        )
        n_ticks = loop.run_batch(t_start_ns, t_end_ns)
        # Capture state mutated through DecisionPollLoop
        self._router_state = loop.state

        # Final snapshot
        if self.state_snapshot is not None:
            self.state_snapshot.snapshot(
                router_state=self._router_state,
                book_state=None,
                time_sync=None,
                brake=self.brake,
                extra={"n_actions": self._n_actions, "n_ticks": n_ticks},
            )

        return OrchestratorResult(
            n_chunks=len(chunk_paths),
            n_records_decoded=n_records,
            n_feature_frames=len(all_frames),
            n_router_actions=self._n_actions,
            n_entries=self._n_entries,
            n_exits=self._n_exits,
            n_flips=self._n_flips,
            n_holds=self._n_holds,
            n_gated=self._n_gated,
            gated_breakdown=dict(self._gated_breakdown),
            n_bridge_sent=self._n_bridge_sent,
            n_brake_fired=self.brake.fire_count,
            elapsed_seconds=time.perf_counter() - t0,
        )

    # ------------------------------------------------------------------
    def _handle_action(
        self,
        t_ns: int,
        action: RouterAction,
        action_callback: Optional[Callable[[int, RouterAction], None]],
    ) -> None:
        """Apply brake -> route to nt8_bridge -> bump counters."""
        # Brake check (uses telemetry snapshot)
        snap = self.telemetry.metrics_snapshot()
        reason = self.brake.check(snap, active_positions=abs(self._router_state.position))
        if reason is not None:
            action = self.brake.apply_to_router(action, self._router_state.position)

        self._n_actions += 1
        if action.kind == "ENTRY":
            self._n_entries += 1
        elif action.kind == "EXIT":
            self._n_exits += 1
        elif action.kind == "FLIP":
            self._n_flips += 1
        elif action.kind == "HOLD":
            self._n_holds += 1
        elif action.kind == "GATED":
            self._n_gated += 1
            self._gated_breakdown[action.gated_reason] = (
                self._gated_breakdown.get(action.gated_reason, 0) + 1
            )

        # Telemetry
        self.telemetry.emit(
            "orchestrator", "router_action",
            ts_ns=t_ns,
            detail={
                "kind": action.kind,
                "direction": action.direction,
                "score": action.score,
                "gated_reason": action.gated_reason,
                "position_after": self._router_state.position,
            },
        )

        # NT8 bridge
        if self.nt8_bridge is not None:
            self.nt8_bridge.send(action)
            self._n_bridge_sent = self.nt8_bridge.n_sent

        # User callback hook
        if action_callback is not None:
            action_callback(t_ns, action)
