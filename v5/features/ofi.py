"""OFI 6-term asymmetric decomposition per spec §16.1.

This is the V5 fix for V4 cross-reference bug #14: V4
`pipeline_v3_noncrossed.py` accumulated size-decreases identically
regardless of cause (Cancel vs Fill), producing Layer-3 Pearson ≈ −0.07
vs Databento native OFI when trade activity was high. The fix
distinguishes the **6 atomic contributions**:

    arrive_bid : Σ size of 'A' on bid   →  bullish  (+)
    cancel_bid : Σ size of 'C' on bid   →  bearish  (−)   (genuine cancel — passive bid pulled)
    fill_bid   : Σ size of 'F' on bid   →  bearish  (−)   (resting bid filled by SELL aggressor)
    arrive_ask : Σ size of 'A' on ask   →  bearish  (−)
    cancel_ask : Σ size of 'C' on ask   →  bullish  (+)   (passive ask pulled)
    fill_ask   : Σ size of 'F' on ask   →  bullish  (+)   (resting ask filled by BUY aggressor)

Canonical signed value (sign convention §16.1 — **positive = bullish**):

    ofi_1s = (arrive_bid - cancel_bid - fill_bid)
           - (arrive_ask - cancel_ask - fill_ask)

i.e. "net passive bid build-up − net passive ask build-up", where a 'fill'
on bid is a loss of passive bid liquidity (sell pressure was realized,
bearish), and a 'fill' on ask is a loss of passive ask liquidity (buy
pressure was realized, bullish).

Implementation:
- Integer arithmetic throughout (spec §14).
- Modify ('M') events are deliberately NOT attributed to OFI; rationale in
  spec §16.1 — a Modify is a size change without an aggressor; treating
  it as add+cancel pair would double-attribute. If a future model needs
  M contribution, expose it as a SEPARATE channel, not folded into OFI.
- Trade ('T') events do not flow through OFI here — they are accounted
  for via per-side Fill ('F') records that the trade_correlator emitted
  alongside each Trade. This is the §3 contract: T+F are emitted as a
  pair, and OFI consumes only F.
- 'R' (Clear/Reset) and 'N' (None / informational) are silently ignored.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

from v5.translator.mbo_msg import MboMsg

# 1-second bar size in nanoseconds.
_BAR_NS: int = 1_000_000_000


@dataclass(frozen=True, slots=True)
class OfiBar:
    """One sealed 1-second OFI bucket. See module docstring for sign convention."""
    bar_start_ns: int
    arrive_bid: int
    cancel_bid: int
    fill_bid: int
    arrive_ask: int
    cancel_ask: int
    fill_ask: int

    @property
    def ofi_1s(self) -> int:
        """Canonical signed OFI per spec §16.1. Positive = bullish."""
        return (self.arrive_bid - self.cancel_bid - self.fill_bid) \
             - (self.arrive_ask - self.cancel_ask - self.fill_ask)


class OfiAccumulator:
    """1-second OFI bucketing with the §16.1 6-term decomposition.

    Bar boundary: integer-divide ts_event_ns by 1e9 (floor-to-second). The
    first event seeds `bar_start_ns`. Subsequent events whose
    `ts_event_ns` lands in a later second cause the prior bar to be
    emitted (returned from `on_event`) and a fresh accumulator to begin.

    The accumulator does NOT itself drive the rest of the feature pipeline
    — `FeaturePipeline` owns coordination; this class is single-purpose
    so it is trivially testable.
    """

    __slots__ = (
        "bar_start_ns",
        "arrive_bid",
        "cancel_bid",
        "fill_bid",
        "arrive_ask",
        "cancel_ask",
        "fill_ask",
        "_started",
    )

    def __init__(self) -> None:
        self.bar_start_ns: int = 0
        self.arrive_bid: int = 0
        self.cancel_bid: int = 0
        self.fill_bid: int = 0
        self.arrive_ask: int = 0
        self.cancel_ask: int = 0
        self.fill_ask: int = 0
        self._started: bool = False

    # ------------------------------------------------------------------
    # Hot path
    # ------------------------------------------------------------------
    def on_event(self, msg: MboMsg) -> Optional[OfiBar]:
        """Ingest one MboMsg.

        Returns a sealed `OfiBar` for the prior 1-second bucket if `msg`
        crossed the second boundary; otherwise None.
        """
        msg_bar = (msg.ts_event_ns // _BAR_NS) * _BAR_NS

        emitted: Optional[OfiBar] = None
        if not self._started:
            self.bar_start_ns = msg_bar
            self._started = True
        elif msg_bar > self.bar_start_ns:
            emitted = self._snapshot()
            self._reset_to(msg_bar)

        # Dispatch — see module docstring for the 6-term mapping.
        a = msg.action
        s = msg.side
        size = msg.size
        if a == "A":
            if s == "B":
                self.arrive_bid += size
            elif s == "A":
                self.arrive_ask += size
        elif a == "C":
            if s == "B":
                self.cancel_bid += size
            elif s == "A":
                self.cancel_ask += size
        elif a == "F":
            if s == "B":
                self.fill_bid += size
            elif s == "A":
                self.fill_ask += size
        # 'M', 'R', 'T', 'N' → no OFI contribution (see module docstring).

        return emitted

    def force_flush(self) -> OfiBar:
        """Emit current bar without ts trigger. Used at end-of-day.

        After force_flush the accumulator is reset to an unstarted state;
        the next on_event will seed a fresh bar from that event's ts.
        """
        bar = self._snapshot()
        self._reset_to(0)
        self._started = False
        return bar

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------
    def _snapshot(self) -> OfiBar:
        return OfiBar(
            bar_start_ns=self.bar_start_ns,
            arrive_bid=self.arrive_bid,
            cancel_bid=self.cancel_bid,
            fill_bid=self.fill_bid,
            arrive_ask=self.arrive_ask,
            cancel_ask=self.cancel_ask,
            fill_ask=self.fill_ask,
        )

    def _reset_to(self, bar_start_ns: int) -> None:
        self.bar_start_ns = bar_start_ns
        self.arrive_bid = 0
        self.cancel_bid = 0
        self.fill_bid = 0
        self.arrive_ask = 0
        self.cancel_ask = 0
        self.fill_ask = 0
