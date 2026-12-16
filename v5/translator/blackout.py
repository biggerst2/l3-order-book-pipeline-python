"""Crossed-book blackout detector / recovery for V5.

Per spec v2.1 §3 / §5 / V4-issue #2:

> When a NEW order arrives that crosses the existing book, V5 marks the
> symbol-book as BLACKOUT (features emit NaN/sentinel), waits for the
> matching cancel/trade that resolves the cross within a 5 ms window,
> and only triggers a snapshot re-request via template 115 if the cross
> persists. Bids are never preemptively evicted.

V4 used a "phantom-above-ask eviction" path that destroyed real bids on
spec-spec-incompatible crosses. V5 does the opposite: KEEP the orders,
mark records as F_PUBLISHER_SPECIFIC (downstream features NaN), and let
the natural cancel/fill flow restore consistency.

This module is small and stateless externally — the BlackoutState lives
inside the Translator. We expose a class so each (symbol) Translator can
hold one.

Spec references:
  §3   reconstruct() — book.would_cross before NEW → blackout_start
  §3.5 (effectively) — 5 ms recovery, snapshot re-request
  §5   "No phantom-above-ask eviction"
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional


# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
BLACKOUT_RECOVERY_NS: int = 5_000_000   # 5 ms (spec §3.5)


@dataclass
class BlackoutState:
    """Per-symbol blackout tracker.

    Fields:
      active: True iff currently in blackout.
      started_ts_ns: ts of the first cross that triggered blackout.
      last_check_ts_ns: ts of most recent recovery check.
      cross_count: how many crosses have fired (for telemetry).
      snapshot_request_fired: True once we've raised the snapshot-trigger
                              for the current blackout (so we don't
                              re-fire it on every UpdateGroup).
    """
    active: bool = False
    started_ts_ns: int = 0
    last_check_ts_ns: int = 0
    cross_count: int = 0
    snapshot_request_fired: bool = False


class BlackoutManager:
    """Detect cross, manage 5 ms recovery, decide when to fire snapshot
    re-request.

    Usage from Translator:
        if book.would_cross(side, price):
            blackout.enter(ts_event_ns)
            continue   # do NOT add the order

        # ... process events ...

        if blackout.should_request_snapshot(ts_event_ns):
            snapshot_request_callback()
    """

    def __init__(self, recovery_ns: int = BLACKOUT_RECOVERY_NS):
        if recovery_ns <= 0:
            raise ValueError(f"recovery_ns must be > 0, got {recovery_ns}")
        self._recovery_ns: int = int(recovery_ns)
        self._state: BlackoutState = BlackoutState()

    # ----- introspection -----
    @property
    def active(self) -> bool:
        return self._state.active

    @property
    def state(self) -> BlackoutState:
        return self._state

    # ----- transitions -----
    def enter(self, ts_ns: int) -> None:
        """Mark blackout active. Idempotent — repeated calls only update
        last_check_ts_ns and bump cross_count.
        """
        if not self._state.active:
            self._state.active = True
            self._state.started_ts_ns = int(ts_ns)
            self._state.snapshot_request_fired = False
        self._state.last_check_ts_ns = int(ts_ns)
        self._state.cross_count += 1

    def clear(self, ts_ns: int) -> None:
        """Explicit recovery — called by Translator when book is no
        longer crossed at end-of-batch.
        """
        if self._state.active:
            self._state.active = False
            self._state.started_ts_ns = 0
            self._state.last_check_ts_ns = int(ts_ns)
            self._state.snapshot_request_fired = False

    def check_recovery(self, ts_ns: int, book) -> bool:
        """Called at end of each UpdateGroup. Returns True if the book
        is no longer crossed AND we cleared the blackout flag.

        `book` is a MinimalBook-compatible interface; we ask for its
        best_bid_ticks and best_ask_ticks.
        """
        if not self._state.active:
            return False
        bb = book.best_bid_ticks()
        ba = book.best_ask_ticks()
        # Not crossed iff bb is None OR ba is None OR bb < ba
        not_crossed = (bb is None) or (ba is None) or (bb < ba)
        self._state.last_check_ts_ns = int(ts_ns)
        if not_crossed:
            self.clear(ts_ns)
            return True
        return False

    def should_request_snapshot(self, ts_ns: int) -> bool:
        """True iff still in blackout AND > recovery_ns has elapsed
        since `started_ts_ns` AND we haven't already fired for this
        blackout cycle.

        The Translator calls this after check_recovery — if it returns
        True, the Translator should invoke its snapshot-request callback
        and the manager flips `snapshot_request_fired = True` so we
        don't spam the callback on subsequent UpdateGroups within the
        same blackout.
        """
        if not self._state.active:
            return False
        if self._state.snapshot_request_fired:
            return False
        if (ts_ns - self._state.started_ts_ns) >= self._recovery_ns:
            self._state.snapshot_request_fired = True
            return True
        return False
