"""FeaturePipeline — assembles per-second FeatureFrames from the
post-translator MboMsg stream.

Spec §16.1 OFI resolution detail (CRITICAL):
  The translator emits Cancel records with `size = 0` per Databento DBN
  convention (size=0 on 'C' signals "order is gone"; the cancelled size
  is implicit from the prior book state). But spec §16.1 wants
  `cancel_bid = Σ size for MboMsg(action='C', side='B')` to be the
  ACTUAL cancelled contracts (for OFI sign+magnitude to be meaningful
  against Databento native OFI).
  Resolution in V5: the pipeline owns the book and looks up the cancelled
  size BEFORE the book deletion happens, and feeds OFI a synthesized
  copy of the MboMsg with the resolved size. The OfiAccumulator API
  stays clean (consumes plain MboMsg).
  Same logic applies to 'F' if a future translator path ever emits F
  with size=0 — we resolve from the book. The current translator
  already emits F with the actual fill_size, so the lookup is a no-op
  in that path.

Single-symbol pipeline. For multi-product runs the daemon (chunk 5) holds
one FeaturePipeline per (symbol, exchange) and never lets state leak
across products.

Responsibilities:
  1. Drive `L3Book.add/modify_size/delete/clear` from MboMsg book actions
     so the BBO snapshot at bar-emission is consistent with the stream.
  2. Drive `OfiAccumulator.on_event` for the 6-term OFI decomposition.
  3. Accumulate trade aggregates (count, volume, OHLC, buy/sell split).
  4. Track health flags (in_blackout, n_events).
  5. On second-rollover, emit a `FeatureFrame` snapshotted from the L3Book
     **after** the bar's events have been applied.

Bar-end semantics:
  The frame is emitted **lazily**, when the FIRST event of the NEXT
  second arrives — that event has not yet been applied to the book or
  accumulators when we snapshot. This guarantees:
    - The BBO snapshot reflects the end-of-bar book state (all events
      of bar N applied; no event of bar N+1 applied yet).
    - The OFI bar accumulator can be sealed with exactly the events that
      belong to bar N.

End-of-stream: call `flush()` to emit the in-flight bar.

Action dispatch into L3Book:
  - 'A': book.add(order_id, side, price_ticks, size)
  - 'C': book.delete(order_id) if has(order_id) else ignore
  - 'M': book.modify_size(order_id, size)   (price-modify is C+A pair from translator)
  - 'F': book.delete(order_id) on resting order  (size 0 after fill = full take)
         If the F carries a non-zero remaining size, that means partial
         fill — the translator emits F with `size = filled_qty`, and the
         book separately receives an M with the new resting size. We
         therefore do NOT touch the book on F unless the order is gone.
         Concretely: the trade_correlator's contract is that F carries
         `size = filled_qty` and the book mutation (delete or modify)
         arrives as a separate 160 record. We honor that here by NOT
         mutating the book on F; F flows only through OFI + trade
         aggregates.
  - 'R': book.clear()
  - 'T': aggregated into trade counters; NOT applied to book.
  - 'N': ignored.

Defensive: book mutations are wrapped to swallow KeyError on unknown
order_ids (can happen on session boundary / replay-start) and log via
a per-pipeline counter `book_error_count` rather than crash. This is the
correct behavior at the feature layer; harder failure modes belong in
the substrate validation layer (chunk 5).
"""
from __future__ import annotations

from typing import Optional

from v5.book.bbo_ring import BboRing
from v5.book.l3_book import L3Book
from v5.features.frame import FeatureFrame
from v5.features.ofi import OfiAccumulator, OfiBar
from v5.translator.mbo_msg import F_PUBLISHER_SPECIFIC, MboMsg

_BAR_NS: int = 1_000_000_000


class FeaturePipeline:
    """Per-symbol per-second feature pipeline. Stateful, single-threaded."""

    __slots__ = (
        "symbol",
        "book",
        "bbo_ring",
        "ofi",
        # Bar state
        "_started",
        "bar_start_ns",
        "open_ticks",
        "high_ticks",
        "low_ticks",
        "close_ticks",
        "trade_count",
        "trade_volume",
        "buy_volume",
        "sell_volume",
        "in_blackout_bar",
        "n_events_bar",
        # Diagnostics
        "book_error_count",
    )

    def __init__(
        self,
        symbol: str,
        book: Optional[L3Book] = None,
        bbo_ring: Optional[BboRing] = None,
    ) -> None:
        self.symbol: str = symbol
        self.book: L3Book = book if book is not None else L3Book()
        # v2.2.1 fix: BBO at frame seal is sourced from bbo_ring (which is
        # fed by the translator-book post-batch — see ReplayHarness). The
        # pipeline-internal `book` is used for cancel-size resolution + the
        # 'M' size-modify path, but its BBO drifts when the MboMsg stream
        # has any reconciliation that bypasses the pure A/C/M/R replay (e.g.
        # the translator's snapshot reconciler emits diff records, not raw
        # state). bbo_ring is the authoritative substrate-quality BBO per
        # spec §16 v2.1.1.
        self.bbo_ring: Optional[BboRing] = bbo_ring
        self.ofi: OfiAccumulator = OfiAccumulator()

        self._started: bool = False
        self.bar_start_ns: int = 0
        self.open_ticks: Optional[int] = None
        self.high_ticks: Optional[int] = None
        self.low_ticks: Optional[int] = None
        self.close_ticks: Optional[int] = None
        self.trade_count: int = 0
        self.trade_volume: int = 0
        self.buy_volume: int = 0
        self.sell_volume: int = 0
        self.in_blackout_bar: bool = False
        self.n_events_bar: int = 0

        self.book_error_count: int = 0

    # ------------------------------------------------------------------
    # Hot path
    # ------------------------------------------------------------------
    def on_event(self, msg: MboMsg) -> Optional[FeatureFrame]:
        """Ingest one MboMsg. Returns a sealed FeatureFrame for the prior
        bar if `msg.ts_event_ns` crossed the 1-second boundary; else None.
        """
        msg_bar = (msg.ts_event_ns // _BAR_NS) * _BAR_NS

        emitted: Optional[FeatureFrame] = None

        # Resolve cancel-size from book BEFORE any mutation — this is what
        # OFI will count (§16.1 spec resolution; see module docstring).
        ofi_msg = self._with_resolved_size(msg)

        if not self._started:
            self.bar_start_ns = msg_bar
            self._started = True
        elif msg_bar > self.bar_start_ns:
            # Seal prior bar BEFORE applying this event (so BBO reflects
            # end-of-bar book state and OFI buckets exactly the prior
            # bar's events).
            ofi_bar = self.ofi.on_event(ofi_msg)  # also rolls OFI to new bar
            emitted = self._seal_frame(ofi_bar)
            self._reset_bar(msg_bar)
            # Continue: also apply this event's book/trade impact below.
            self._apply_to_book(msg)
            self._apply_trade(msg)
            self._apply_health(msg)
            self.n_events_bar += 1
            return emitted

        # Same bar — feed OFI, book, trade, health in that order. OFI
        # returns None here (no boundary cross).
        self.ofi.on_event(ofi_msg)
        self._apply_to_book(msg)
        self._apply_trade(msg)
        self._apply_health(msg)
        self.n_events_bar += 1
        return None

    def flush(self) -> Optional[FeatureFrame]:
        """Emit the in-flight bar. Returns None if no event was ever seen."""
        if not self._started:
            return None
        ofi_bar = self.ofi.force_flush()
        frame = self._seal_frame(ofi_bar)
        self._reset_bar(0)
        self._started = False
        return frame

    # ------------------------------------------------------------------
    # Sub-handlers
    # ------------------------------------------------------------------
    def _with_resolved_size(self, msg: MboMsg) -> MboMsg:
        """Return msg with `size` resolved to the actual contracts affected.

        For 'C' (Cancel): the translator emits size=0 per Databento DBN
        convention. §16.1 wants the cancelled contract count. We look it
        up from the book BEFORE the deletion. If the book doesn't know the
        order, fall back to msg.size (which will be 0 — counts nothing).

        For 'F' (Fill): the translator already emits the actual fill_size,
        so we trust msg.size as-is. (Defensive: if a future translator
        path emits F with size=0, we resolve from book.)

        All other actions return msg unchanged.
        """
        a = msg.action
        if a not in ("C", "F"):
            return msg
        if msg.size > 0:
            return msg
        resolved = self.book.get_size(msg.order_id)
        if resolved <= 0:
            return msg
        return MboMsg(
            action=msg.action,
            side=msg.side,
            order_id=msg.order_id,
            price_ticks=msg.price_ticks,
            size=resolved,
            ts_event_ns=msg.ts_event_ns,
            ts_recv_ns=msg.ts_recv_ns,
            intra_seq=msg.intra_seq,
            flags=msg.flags,
        )

    def _apply_to_book(self, msg: MboMsg) -> None:
        """Mutate the L3Book per the action. See module docstring for the
        F-vs-book contract.
        """
        a = msg.action
        try:
            if a == "A":
                if msg.side in ("B", "A") and msg.size > 0:
                    self.book.add(msg.order_id, msg.side,
                                  msg.price_ticks, msg.size)
            elif a == "C":
                if self.book.has(msg.order_id):
                    self.book.delete(msg.order_id)
            elif a == "M":
                if self.book.has(msg.order_id) and msg.size > 0:
                    self.book.modify_size(msg.order_id, msg.size)
            elif a == "R":
                self.book.clear()
            # 'F', 'T', 'N' → no book mutation here.
        except (KeyError, ValueError):
            self.book_error_count += 1

    def _apply_trade(self, msg: MboMsg) -> None:
        """Trade-aggregate sink. Only 'T' records contribute.

        Side semantics on T (spec §16, translator §3):
          'B' → aggressor was BUY  → buy_volume
          'A' → aggressor was SELL → sell_volume
          'N' → ambiguous          → counted in volume + OHLC but neither side
        """
        if msg.action != "T":
            return
        px = msg.price_ticks
        sz = msg.size
        self.trade_count += 1
        self.trade_volume += sz
        if self.open_ticks is None:
            self.open_ticks = px
            self.high_ticks = px
            self.low_ticks = px
        else:
            if px > self.high_ticks:           # type: ignore[operator]
                self.high_ticks = px
            if px < self.low_ticks:            # type: ignore[operator]
                self.low_ticks = px
        self.close_ticks = px
        if msg.side == "B":
            self.buy_volume += sz
        elif msg.side == "A":
            self.sell_volume += sz
        # 'N' — counted in volume + OHLC but not buy/sell split.

    def _apply_health(self, msg: MboMsg) -> None:
        if msg.flags & F_PUBLISHER_SPECIFIC:
            self.in_blackout_bar = True

    # ------------------------------------------------------------------
    # Sealing
    # ------------------------------------------------------------------
    def _seal_frame(self, ofi_bar: OfiBar) -> FeatureFrame:
        # v2.2.1: prefer bbo_ring (fed by translator_book) over self.book.
        # self.book is a feature-pipeline-internal reconstruction that
        # tracks state for cancel-size resolution + size modify, but its
        # BBO can drift from the translator_book under snapshot
        # reconciliation paths. bbo_ring is authoritative.
        bid: Optional[int] = None
        ask: Optional[int] = None
        bid_size: int = 0
        ask_size: int = 0
        if self.bbo_ring is not None:
            # Look up just after bar end (use bar_start + 1s - 1ns to get
            # most recent snapshot within the bar).
            lookup_ts = self.bar_start_ns + _BAR_NS - 1
            snap = self.bbo_ring.lookup(lookup_ts)
            if snap is not None:
                bid = snap.bid_ticks
                ask = snap.ask_ticks
                bid_size = snap.bid_size or 0
                ask_size = snap.ask_size or 0
        if bid is None and ask is None:
            # Fallback to internal book if bbo_ring is empty (e.g. cold start)
            bid = self.book.best_bid_ticks()
            ask = self.book.best_ask_ticks()
            if bid is not None:
                top = self.book.top_n_levels("B", 1)
                if top:
                    bid_size = top[0][1]
            if ask is not None:
                top = self.book.top_n_levels("A", 1)
                if top:
                    ask_size = top[0][1]

        # v2.2.2 TERTIARY FIX: defensive NaN on crossed book.
        # If book is in cross state at end of bar (bid >= ask), spec §10
        # mandates features emit NaN/sentinel rather than poison
        # downstream. We aggressively NaN bid/ask/sizes here so model
        # inputs never see crossed substrate state. The OFI 6-term
        # counters are unaffected (they're per-event delta accumulators).
        if bid is not None and ask is not None and bid >= ask:
            bid = None
            ask = None
            bid_size = 0
            ask_size = 0

        mid_ticks: Optional[float] = None
        quoted_spread_ticks: Optional[int] = None
        if bid is not None and ask is not None:
            mid_ticks = (bid + ask) / 2.0
            quoted_spread_ticks = ask - bid

        book_imbalance: Optional[float] = None
        denom = bid_size + ask_size
        if denom > 0:
            book_imbalance = (bid_size - ask_size) / denom

        trade_delta = self.buy_volume - self.sell_volume

        # ----------------------------------------------------------------
        # Path A depth-exhaustion features (2026-05-19).
        # See docstring on FeatureFrame.depth_exhausted_side / _stale.
        #
        # depth_exhausted_side: parallel raw L3 read at current best.
        # Mathematically always 0 in V5 because L3Book maintains BBO
        # consistency (best price always points at a non-empty level).
        # Emitted for HARD-GATE comparison vs canonical's zero-side rate.
        # ----------------------------------------------------------------
        depth_exhausted_side: int = 0
        cur_bb = self.book.best_bid_ticks()
        cur_ba = self.book.best_ask_ticks()
        cur_bb_sz = self.book.level_size("B", cur_bb) if cur_bb is not None else 0
        cur_ba_sz = self.book.level_size("A", cur_ba) if cur_ba is not None else 0
        if cur_ba_sz == 0 and cur_bb_sz > 0:
            depth_exhausted_side = +1
        elif cur_bb_sz == 0 and cur_ba_sz > 0:
            depth_exhausted_side = -1
        # Both 0 → leave as 0 (ambiguous; canonical doesn't tag this either)

        # depth_exhausted_side_stale: closest in-V5 analogue to canonical
        # F_LAST PRICE-overlay mechanic. We look up the PREVIOUS BboRing
        # snapshot's prices (one snapshot back from the most-recent at
        # bar-end) and query CURRENT L3Book depth at those stale prices.
        # If a stale level has been fully consumed since the prior
        # snapshot, the depth read is 0 even though the book has depth
        # at the now-current best.
        depth_exhausted_side_stale: int = 0
        if self.bbo_ring is not None:
            lookup_ts = self.bar_start_ns + _BAR_NS - 1
            prev_snap = self.bbo_ring.lookup_prev(lookup_ts)
            if prev_snap is not None:
                stale_bb = prev_snap.bid_ticks
                stale_ba = prev_snap.ask_ticks
                stale_bb_sz = (self.book.level_size("B", stale_bb)
                               if stale_bb is not None else 0)
                stale_ba_sz = (self.book.level_size("A", stale_ba)
                               if stale_ba is not None else 0)
                if stale_ba_sz == 0 and stale_bb_sz > 0:
                    depth_exhausted_side_stale = +1
                elif stale_bb_sz == 0 and stale_ba_sz > 0:
                    depth_exhausted_side_stale = -1

        return FeatureFrame(
            ts_event_ns=self.bar_start_ns,
            symbol=self.symbol,
            bid_ticks=bid,
            ask_ticks=ask,
            bid_size=bid_size,
            ask_size=ask_size,
            mid_ticks=mid_ticks,
            quoted_spread_ticks=quoted_spread_ticks,
            book_imbalance=book_imbalance,
            arrive_bid=ofi_bar.arrive_bid,
            cancel_bid=ofi_bar.cancel_bid,
            fill_bid=ofi_bar.fill_bid,
            arrive_ask=ofi_bar.arrive_ask,
            cancel_ask=ofi_bar.cancel_ask,
            fill_ask=ofi_bar.fill_ask,
            ofi_1s=ofi_bar.ofi_1s,
            trade_count=self.trade_count,
            trade_volume=self.trade_volume,
            buy_volume=self.buy_volume,
            sell_volume=self.sell_volume,
            trade_delta=trade_delta,
            open_ticks=self.open_ticks,
            high_ticks=self.high_ticks,
            low_ticks=self.low_ticks,
            close_ticks=self.close_ticks,
            in_blackout=self.in_blackout_bar,
            n_events=self.n_events_bar,
            depth_exhausted_side=depth_exhausted_side,
            depth_exhausted_side_stale=depth_exhausted_side_stale,
        )

    def _reset_bar(self, bar_start_ns: int) -> None:
        self.bar_start_ns = bar_start_ns
        self.open_ticks = None
        self.high_ticks = None
        self.low_ticks = None
        self.close_ticks = None
        self.trade_count = 0
        self.trade_volume = 0
        self.buy_volume = 0
        self.sell_volume = 0
        self.in_blackout_bar = False
        self.n_events_bar = 0
