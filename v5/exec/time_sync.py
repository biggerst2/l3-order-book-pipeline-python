"""time_sync — translate NT8 wall-clock <-> exchange matching-engine time
per spec v2.1 §11.

Canonical timeline = exchange ts_event_ns (Rithmic source_ssboe*1e9 +
source_nsecs). NT8 wall-clock timestamps in live signal logs are
translated via a recorded NT8↔exchange offset, measured per session
from 151 BestBidOffer arrival times.

For Phase 0 batch mode: identity (offset = 0). For Phase 1+ live: actual
calibration accrues samples and uses the median offset (robust against
NTP jitter / outlier hello-packet round-trips).

Median (not mean) on purpose: a single bad sample (e.g. paused VM) can
skew mean by minutes and corrupt every subsequent gating decision; the
median absorbs such outliers without explicit clipping.
"""
from __future__ import annotations

from typing import Iterable, List, Optional, Tuple


class TimeSync:
    """NT8 wall-clock ↔ exchange matching-engine time translator.

    Attributes:
        offset_ns: nt8_ns + offset_ns ≈ exchange_ns. Computed as median
            of (exchange_ns - nt8_ns) across calibrated samples.
        n_samples: count of calibration samples held.
    """

    __slots__ = ("_samples", "_offset_ns")

    def __init__(
        self,
        samples: Optional[Iterable[Tuple[int, int]]] = None,
    ) -> None:
        """samples: iterable of (nt8_wallclock_ns, exchange_ts_event_ns)."""
        self._samples: List[Tuple[int, int]] = []
        self._offset_ns: int = 0
        if samples is not None:
            for nt8_ns, ex_ns in samples:
                self.calibrate(nt8_ns, ex_ns)

    # ------------------------------------------------------------------
    @property
    def offset_ns(self) -> int:
        return self._offset_ns

    @property
    def n_samples(self) -> int:
        return len(self._samples)

    # ------------------------------------------------------------------
    def calibrate(self, nt8_ns: int, exchange_ns: int) -> None:
        """Append one (nt8, exchange) sample and recompute offset.

        Offset = median(exchange_i - nt8_i) over all samples.
        """
        self._samples.append((int(nt8_ns), int(exchange_ns)))
        self._recompute_offset()

    # ------------------------------------------------------------------
    def reset(self) -> None:
        """Drop all calibration samples (e.g. on session restart)."""
        self._samples.clear()
        self._offset_ns = 0

    # ------------------------------------------------------------------
    def nt8_to_exchange(self, nt8_ns: int) -> int:
        return int(nt8_ns) + self._offset_ns

    def exchange_to_nt8(self, exchange_ns: int) -> int:
        return int(exchange_ns) - self._offset_ns

    # ------------------------------------------------------------------
    def _recompute_offset(self) -> None:
        if not self._samples:
            self._offset_ns = 0
            return
        diffs = sorted(ex - nt for nt, ex in self._samples)
        n = len(diffs)
        if n % 2 == 1:
            self._offset_ns = diffs[n // 2]
        else:
            # Even count: integer mean of two middle elements (floor-div
            # avoids float ns drift).
            mid_lo = diffs[n // 2 - 1]
            mid_hi = diffs[n // 2]
            self._offset_ns = (mid_lo + mid_hi) // 2
