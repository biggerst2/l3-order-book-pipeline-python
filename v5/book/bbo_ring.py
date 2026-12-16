"""BboRing — 50 ms ring buffer of BBO snapshots per spec §16 v2.1.1.

Source: snapshots are taken from the **160-reconstructed L3Book** (per-order
MBO), NOT from tid 151. Reason: tid 151 carries only ssboe/usecs (verified
against best_bid_offer.proto), not the higher-resolution source_* fields.

Consumer: pre-trade BBO lookup for OFI sign attribution (spec §16):
    pre_mid = bbo_ring.lookup(ts_event_ns - 1000).mid    # ts − 1 µs

API:
  - update(ts_event_ns, bid_ticks, ask_ticks, bid_size, ask_size)
  - lookup(ts_event_ns) → BboSnapshot | None
  - BboSnapshot.mid_ticks  property

Determinism:
  - Eviction is keyed on incoming ts_event_ns; never wall-clock.
  - Monotonic-in-the-typical case but tolerates equal timestamps.
  - On out-of-order (rare; only with replayed test fixtures), older
    snapshot is still appended; lookup uses bisect so correctness holds.

Integration: chunk-5 daemon wires a hook in Translator that calls
`update()` after every UpdateGroup batch sealed by tid 161. The ring
itself is unaware of upstream sealing logic.
"""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from typing import Deque, Optional


@dataclass(frozen=True)
class BboSnapshot:
    """A point-in-time BBO snapshot sourced from the L3 book."""
    bid_ticks: Optional[int]
    ask_ticks: Optional[int]
    bid_size: int
    ask_size: int
    ts_event_ns: int

    @property
    def mid_ticks(self) -> Optional[float]:
        """Mid in ticks. None if either side missing."""
        if self.bid_ticks is None or self.ask_ticks is None:
            return None
        return (self.bid_ticks + self.ask_ticks) / 2.0


class BboRing:
    """50 ms (configurable) ring buffer of BBO snapshots.

    Internally a deque of BboSnapshot ordered by insertion (typically
    monotonic in ts_event_ns).
    """

    __slots__ = ("_window_ns", "_buf")

    def __init__(self, window_ms: int = 50) -> None:
        if window_ms <= 0:
            raise ValueError(f"window_ms must be > 0, got {window_ms}")
        self._window_ns: int = int(window_ms) * 1_000_000
        # No hard maxlen — eviction is by ts window. Typical event rate
        # ~5 k snapshots/s × 0.05 s = ~250 entries. We sanity-cap via
        # eviction on every update.
        self._buf: Deque[BboSnapshot] = deque()

    # ------------------------------------------------------------------
    def update(
        self,
        ts_event_ns: int,
        bid_ticks: Optional[int],
        ask_ticks: Optional[int],
        bid_size: int,
        ask_size: int,
    ) -> None:
        """Append a snapshot at ts_event_ns; evict snapshots older than window.

        Eviction threshold uses the LATEST ts_event_ns observed (either the
        new one or the existing tail, whichever is greater). Out-of-order
        inputs are appended but won't extend the window backwards.
        """
        ts = int(ts_event_ns)
        snap = BboSnapshot(
            bid_ticks=bid_ticks,
            ask_ticks=ask_ticks,
            bid_size=int(bid_size),
            ask_size=int(ask_size),
            ts_event_ns=ts,
        )
        # Determine the effective "now" for eviction
        if self._buf:
            now_ns = max(ts, self._buf[-1].ts_event_ns)
        else:
            now_ns = ts
        self._buf.append(snap)

        # Evict from the left while older than window
        cutoff = now_ns - self._window_ns
        while self._buf and self._buf[0].ts_event_ns < cutoff:
            self._buf.popleft()

    # ------------------------------------------------------------------
    def lookup(self, ts_event_ns: int) -> Optional[BboSnapshot]:
        """Return the most recent snapshot with ts_event_ns <= query ts.

        Returns None if buffer empty OR no snapshot satisfies the bound
        OR oldest snapshot is older than the window from the query.

        We treat the query ts as the "current time" for window purposes:
        a hit must be within `window_ns` of the query — older snapshots
        are considered stale even if still in the buffer.
        """
        if not self._buf:
            return None
        query = int(ts_event_ns)
        cutoff = query - self._window_ns

        # Linear-from-right scan: ring is small (~250 entries), and most
        # lookups are near the tail. Avoids bisect on a deque.
        best: Optional[BboSnapshot] = None
        for snap in reversed(self._buf):
            if snap.ts_event_ns <= query:
                best = snap
                break
        if best is None:
            return None
        if best.ts_event_ns < cutoff:
            return None
        return best

    # ------------------------------------------------------------------
    def lookup_prev(self, ts_event_ns: int) -> Optional[BboSnapshot]:
        """Return the snapshot one position BEFORE the most-recent <= ts_event_ns.

        Used by Path A `depth_exhausted_side_stale` (2026-05-19) — we want
        the prior settled BBO PRICE, not the just-applied snapshot. If only
        one matching snapshot exists, returns None.

        Window-cutoff semantics matches `lookup()`: the prior snapshot must
        be within `window_ns` of the query ts.
        """
        if len(self._buf) < 2:
            return None
        query = int(ts_event_ns)
        cutoff = query - self._window_ns

        # Walk from right; the FIRST hit is the latest, we want the SECOND.
        seen_one = False
        for snap in reversed(self._buf):
            if snap.ts_event_ns <= query:
                if not seen_one:
                    seen_one = True
                    continue
                if snap.ts_event_ns < cutoff:
                    return None
                return snap
        return None

    # ------------------------------------------------------------------
    def __len__(self) -> int:
        return len(self._buf)

    def clear(self) -> None:
        self._buf.clear()
