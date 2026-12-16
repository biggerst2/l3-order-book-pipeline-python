"""decision_poll — shared 100 ms batch/live loop per spec v2.1 §6.

Both batch and live evaluate the router at 100 ms wall-clock cadence.
The only difference is the time source and the feature source:

  - Batch: synthetic clock advances in 100 ms increments derived from
           the chunk's [t_start_ns, t_end_ns] envelope. FeatureSourceBatch
           wraps a sorted list of FeatureFrames; lookup(t) returns the
           most-recent frame with ts_event_ns <= t.

  - Live:  asyncio.sleep(0.1) between iterations. FeatureSourceLive is a
           stub that reads from in-memory daemon state (chunk 6b).

Both call the same `router.evaluate(features, t_ns, state)` and apply
identical state transitions, yielding bit-identical action sequences
when fed bit-identical (features, t_ns) inputs — the entire point of
the V5 equivalence layer.
"""
from __future__ import annotations

import bisect
from typing import Callable, List, Optional, Protocol

from v5.exec.router_core import (
    Router,
    RouterAction,
    RouterState,
    apply_action,
)
from v5.features.frame import FeatureFrame


POLL_INTERVAL_NS_DEFAULT = 100_000_000  # 100 ms


# ---------------------------------------------------------------------------
# FeatureSource interface
# ---------------------------------------------------------------------------
class FeatureSourceInterface(Protocol):
    def lookup(self, t_ns: int) -> Optional[FeatureFrame]:
        """Return the most recent FeatureFrame with ts_event_ns <= t_ns,
        or None if no such frame exists."""
        ...


class FeatureSourceBatch:
    """Wraps a sorted-by-ts_event_ns list of FeatureFrames for batch replay.

    Construction: caller passes the full list of frames produced by the
    ReplayHarness (or streamed via callback in streaming mode). Lookups
    use binary search.

    The list MUST be sorted by ts_event_ns ascending; ReplayHarness
    emits in causal order, so this is automatic. We add an internal
    assert in debug mode (caller responsibility otherwise).
    """
    __slots__ = ("_frames", "_keys")

    def __init__(self, frames: List[FeatureFrame], *, check_sorted: bool = False):
        if check_sorted:
            for i in range(1, len(frames)):
                if frames[i].ts_event_ns < frames[i - 1].ts_event_ns:
                    raise ValueError(
                        f"frames must be sorted by ts_event_ns; "
                        f"violation at index {i}: "
                        f"{frames[i - 1].ts_event_ns} > {frames[i].ts_event_ns}"
                    )
        self._frames = list(frames)
        self._keys = [f.ts_event_ns for f in self._frames]

    def lookup(self, t_ns: int) -> Optional[FeatureFrame]:
        if not self._frames:
            return None
        # Find rightmost index with key <= t_ns.
        # bisect_right gives insertion point; idx-1 is the wanted frame.
        idx = bisect.bisect_right(self._keys, int(t_ns))
        if idx == 0:
            return None
        return self._frames[idx - 1]

    def __len__(self) -> int:
        return len(self._frames)


class FeatureSourceLive:
    """Stub for chunk 6b. Exposes the same `lookup(t_ns)` API but reads
    from a mutable in-memory daemon state. The daemon appends frames
    via `push()` as the feature pipeline emits them.

    For chunk 6a we ship a minimal in-memory version sufficient to
    sanity-test the API contract. The chunk-6b daemon replaces this with
    a thread-safe ring keyed on ts_event_ns.
    """
    __slots__ = ("_latest",)

    def __init__(self) -> None:
        self._latest: Optional[FeatureFrame] = None

    def push(self, frame: FeatureFrame) -> None:
        # Monotonic-or-equal in ts_event_ns; we keep only the latest.
        if self._latest is None or frame.ts_event_ns >= self._latest.ts_event_ns:
            self._latest = frame

    def lookup(self, t_ns: int) -> Optional[FeatureFrame]:
        f = self._latest
        if f is None:
            return None
        if f.ts_event_ns > int(t_ns):
            return None
        return f


# ---------------------------------------------------------------------------
# DecisionPollLoop
# ---------------------------------------------------------------------------
class DecisionPollLoop:
    """The shared loop. Identical code path for batch and live."""

    __slots__ = (
        "_feature_source", "_router", "_state",
        "_callback", "_poll_interval_ns",
    )

    def __init__(
        self,
        *,
        feature_source: FeatureSourceInterface,
        router: Router,
        callback: Callable[[int, RouterAction], None],
        poll_interval_ns: int = POLL_INTERVAL_NS_DEFAULT,
        state: Optional[RouterState] = None,
    ) -> None:
        if poll_interval_ns <= 0:
            raise ValueError(f"poll_interval_ns must be > 0, got {poll_interval_ns}")
        self._feature_source = feature_source
        self._router = router
        self._callback = callback
        self._poll_interval_ns = int(poll_interval_ns)
        self._state = state if state is not None else RouterState()

    # ------------------------------------------------------------------
    @property
    def state(self) -> RouterState:
        return self._state

    # ------------------------------------------------------------------
    def run_batch(self, t_start_ns: int, t_end_ns: int) -> int:
        """Iterate from t_start_ns to t_end_ns in poll_interval_ns steps.

        At each tick t, fetch most-recent feature with ts <= t and call
        router.evaluate. Emits action via callback. Returns the number
        of ticks evaluated.
        """
        if t_end_ns < t_start_ns:
            return 0
        t = int(t_start_ns)
        end = int(t_end_ns)
        step = self._poll_interval_ns
        n_ticks = 0
        while t <= end:
            features = self._feature_source.lookup(t)
            action = self._router.evaluate(features, t, self._state)
            # Advance warmup_bars_seen by one per poll tick — but only
            # AFTER first feature has arrived (avoids burning warmup on
            # the dead time before any feature is published).
            if features is not None:
                self._state.warmup_bars_seen = min(
                    self._state.warmup_bars_seen + 1,
                    self._router.config.warmup_bars,
                )
            self._state = apply_action(self._state, action)
            self._callback(t, action)
            n_ticks += 1
            t += step
        return n_ticks

    # ------------------------------------------------------------------
    async def run_live(
        self,
        *,
        wallclock_to_exchange_ns: Optional[Callable[[int], int]] = None,
        stop_event=None,
    ) -> None:
        """Live loop. Chunk-6b daemon wires this up; chunk-6a ships the
        body for API completeness.

        wallclock_to_exchange_ns:
            Caller supplies a translator (e.g. TimeSync.nt8_to_exchange)
            so the router sees exchange-time t_ns. Defaults to identity.
        stop_event:
            Optional asyncio.Event to break the loop. Required in
            production; tests can pass None for a single iteration via
            an external mechanism.
        """
        import asyncio
        import time as _time

        identity = (wallclock_to_exchange_ns is None)
        sleep_s = self._poll_interval_ns / 1e9
        while True:
            if stop_event is not None and stop_event.is_set():
                return
            wall_ns = _time.time_ns()
            t_ns = wall_ns if identity else int(wallclock_to_exchange_ns(wall_ns))
            features = self._feature_source.lookup(t_ns)
            action = self._router.evaluate(features, t_ns, self._state)
            if features is not None:
                self._state.warmup_bars_seen = min(
                    self._state.warmup_bars_seen + 1,
                    self._router.config.warmup_bars,
                )
            self._state = apply_action(self._state, action)
            self._callback(t_ns, action)
            await asyncio.sleep(sleep_s)
