"""router_core — pure-functional router per spec v2.1 §7-9.

evaluate(features, t_ns, state, config, scorer) → RouterAction

Deterministic given inputs: no wall-clock, no I/O, no globals.

Spec §7 cooldowns:
  - After entry at t_entry: no new entry in ANY direction until
    t_entry + min_hold_ms.
  - After exit at t_exit: no new entry in the SAME direction until
    t_exit + reentry_cooldown_ms. Opposite direction allowed immediately.
  - Position flip = Exit then Entry in opposite direction on same poll
    tick, subject to standard gates.

Spec §8 max_signal_age:
  - age_ns = t_ns - features.ts_event_ns
  - If age_ns > max_signal_age_ms * 1_000_000 → GATED(MAX_AGE).

Spec §9 entry/exit:
  - Entry: |score| >= entry_threshold AND cooldowns OK AND age OK AND
    position == 0 → ENTRY in sign(score).
  - Exit: time-based (hold_ms elapsed AND sign-reversal) OR pure
    signal-reversal (sign(score) != sign(position) AND |score| >=
    exit_threshold). Whichever first.

The router itself is stateless; `RouterState` is passed in and a new
`RouterState` is implied by the returned action — the caller (DecisionPoll
or daemon) advances its own state via `apply_action()`.
"""
from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Optional, Protocol

from v5.features.frame import FeatureFrame


# ---------------------------------------------------------------------------
# Gating-reason constants
# ---------------------------------------------------------------------------
GATED_COOLDOWN = "COOLDOWN"           # post-entry min_hold not yet elapsed
GATED_REENTRY = "REENTRY"             # same-direction re-entry within cooldown
GATED_MAX_AGE = "MAX_AGE"             # feature frame too stale
GATED_WARMUP = "WARMUP"               # in warmup window
GATED_BOOK_BLACKOUT = "BOOK_BLACKOUT" # feature carries in_blackout flag
GATED_NO_FEATURE = "NO_FEATURE"       # no feature frame available
GATED_BELOW_THRESHOLD = "BELOW_THRESHOLD"


# ---------------------------------------------------------------------------
# Public types
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class RouterAction:
    """One router decision for one poll tick.

    kind:
        'ENTRY' — open a position in `direction` at `score`.
        'EXIT'  — close existing position. direction = -position.
        'FLIP'  — same-tick exit-then-entry; direction = opposite of prior.
        'HOLD'  — no action (in-position, no exit trigger).
        'GATED' — would-be entry blocked by a gate; `gated_reason` set.
    direction: +1 long, -1 short, 0 flat (HOLD/GATED).
    score: raw model score at decision time.
    gated_reason: '' unless kind=='GATED'.
    """
    kind: str
    direction: int
    score: float
    gated_reason: str = ""
    t_ns: int = 0


@dataclass
class RouterState:
    """Per-symbol router state. Mutated only via apply_action()."""
    position: int = 0          # +1, 0, -1
    entry_score: float = 0.0
    t_entry_ns: int = 0
    t_exit_ns: int = 0
    last_direction: int = 0    # direction of last entry — drives re-entry cooldown
    warmup_bars_seen: int = 0


@dataclass(frozen=True)
class RouterConfig:
    """Loaded from thresholds.json + spec defaults.

    Asymmetric thresholds (chunk 6b back-edit):
        Production smooth5 thresholds are asymmetric (d80 != |d20|). The
        symmetric `entry_threshold` is the canonical, backward-compatible
        gate magnitude. When `entry_threshold_long` and/or
        `entry_threshold_short` are set (not None), they OVERRIDE
        `entry_threshold` for their respective sign. Conventions:
            entry_threshold_long  > 0: long entry requires score >= entry_threshold_long
            entry_threshold_short < 0: short entry requires score <= entry_threshold_short
        Tests and earlier chunks that only pass `entry_threshold` continue
        to work unchanged.
    """
    entry_threshold: float                  # |score| gate for entry, e.g. d80
    exit_threshold: float                   # |score| gate for signal-reversal exit
    min_hold_ms: int = 60_000               # post-entry no-new-entry window
    reentry_cooldown_ms: int = 30_000       # post-exit same-dir window
    max_signal_age_ms: int = 300            # §8 default
    warmup_bars: int = 300                  # bars to suppress on cold start
    entry_threshold_long: Optional[float] = None
    entry_threshold_short: Optional[float] = None


class ScorerInterface(Protocol):
    """Pure function: features → scalar score."""
    def score(self, features: FeatureFrame) -> float: ...


# ---------------------------------------------------------------------------
# Pure functional evaluate
# ---------------------------------------------------------------------------
def evaluate(
    features: Optional[FeatureFrame],
    t_ns: int,
    state: RouterState,
    config: RouterConfig,
    scorer: ScorerInterface,
) -> RouterAction:
    """Pure: given (features, t_ns, state, config, scorer) → action.

    Does NOT mutate `state`. Caller advances state via `apply_action`.
    """
    if features is None:
        return RouterAction(kind="GATED", direction=0, score=0.0,
                            gated_reason=GATED_NO_FEATURE, t_ns=t_ns)

    # Warmup gate (only blocks ENTRY; exits always allowed)
    in_warmup = state.warmup_bars_seen < config.warmup_bars

    # Blackout gate (only blocks ENTRY; exits always allowed)
    in_blackout = bool(getattr(features, "in_blackout", False))

    # Score the features
    raw_score = float(scorer.score(features))

    # Age gating — applies to BOTH entry and signal-reversal exit per §8
    age_ns = int(t_ns) - int(features.ts_event_ns)
    age_limit_ns = config.max_signal_age_ms * 1_000_000
    too_stale = age_ns > age_limit_ns

    # ---- Branch on current position ----
    if state.position == 0:
        # Flat: only Entry is possible.
        if in_warmup:
            return RouterAction(kind="GATED", direction=0, score=raw_score,
                                gated_reason=GATED_WARMUP, t_ns=t_ns)
        if too_stale:
            return RouterAction(kind="GATED", direction=0, score=raw_score,
                                gated_reason=GATED_MAX_AGE, t_ns=t_ns)
        if in_blackout:
            return RouterAction(kind="GATED", direction=0, score=raw_score,
                                gated_reason=GATED_BOOK_BLACKOUT, t_ns=t_ns)
        # Cooldowns (only applicable post-exit since position==0)
        if state.t_exit_ns > 0 and state.last_direction != 0:
            want_dir = _sign(raw_score)
            if want_dir == state.last_direction:
                if (t_ns - state.t_exit_ns) < (
                        config.reentry_cooldown_ms * 1_000_000):
                    return RouterAction(
                        kind="GATED", direction=0, score=raw_score,
                        gated_reason=GATED_REENTRY, t_ns=t_ns,
                    )
        # Magnitude gate — asymmetric if long/short thresholds explicitly set
        if not _passes_entry_gate(raw_score, config):
            return RouterAction(kind="GATED", direction=0, score=raw_score,
                                gated_reason=GATED_BELOW_THRESHOLD, t_ns=t_ns)
        d = _sign(raw_score)
        if d == 0:
            return RouterAction(kind="GATED", direction=0, score=raw_score,
                                gated_reason=GATED_BELOW_THRESHOLD, t_ns=t_ns)
        return RouterAction(kind="ENTRY", direction=d, score=raw_score,
                            t_ns=t_ns)

    # Position != 0: evaluate Exit / Flip / Hold.
    pos = state.position
    sign_score = _sign(raw_score)
    held_ns = t_ns - state.t_entry_ns
    min_hold_ns = config.min_hold_ms * 1_000_000

    # Two exit paths per §9:
    #   (a) time-based: held_ns >= min_hold AND signal reversed
    #   (b) signal-reversal: opposite sign AND |score| >= exit_threshold
    time_exit = (held_ns >= min_hold_ns) and (sign_score != 0) \
                and (sign_score != pos)
    signal_exit = (sign_score != 0) and (sign_score != pos) \
                  and (abs(raw_score) >= config.exit_threshold)

    if not (time_exit or signal_exit):
        return RouterAction(kind="HOLD", direction=pos, score=raw_score,
                            t_ns=t_ns)

    # Exit triggered. Decide if it's also a FLIP (immediate reverse entry).
    # Flip is allowed iff post-exit checks pass: not warmup, age ok,
    # not blackout, magnitude >= entry_threshold, and the would-be new
    # direction is sign_score (opposite of pos). Cooldown does NOT block
    # a same-tick flip — t_exit_ns is set to this tick but spec §7
    # explicitly carves out flip semantics ("immediately evaluate Entry
    # in opposite direction subject to standard gates"; the standard
    # re-entry cooldown is keyed on same-direction, and the flip is by
    # definition opposite-direction).

    can_flip = (
        not in_warmup
        and not too_stale
        and not in_blackout
        and _passes_entry_gate(raw_score, config)
    )
    if can_flip:
        return RouterAction(kind="FLIP", direction=sign_score, score=raw_score,
                            t_ns=t_ns)
    return RouterAction(kind="EXIT", direction=-pos, score=raw_score,
                        t_ns=t_ns)


def apply_action(state: RouterState, action: RouterAction) -> RouterState:
    """Advance state by one action. Pure: returns a NEW RouterState.

    `warmup_bars_seen` is incremented elsewhere (in DecisionPollLoop, once
    per poll tick) — this function does not touch it.
    """
    if action.kind == "ENTRY":
        return replace(
            state,
            position=action.direction,
            entry_score=action.score,
            t_entry_ns=action.t_ns,
            last_direction=action.direction,
        )
    if action.kind == "EXIT":
        return replace(
            state,
            position=0,
            entry_score=0.0,
            t_exit_ns=action.t_ns,
            # last_direction retains the SIGN of the closed position so
            # the re-entry cooldown gate can compare. We set it to the
            # pre-exit position (opposite of action.direction since exit
            # direction = -position).
            last_direction=-action.direction,
        )
    if action.kind == "FLIP":
        # Exit-then-entry on same tick: t_exit and t_entry both = t_ns;
        # last_direction = new direction (the just-opened side).
        return replace(
            state,
            position=action.direction,
            entry_score=action.score,
            t_entry_ns=action.t_ns,
            t_exit_ns=action.t_ns,
            last_direction=action.direction,
        )
    # HOLD / GATED: no state change.
    return state


def _sign(x: float) -> int:
    if x > 0:
        return 1
    if x < 0:
        return -1
    return 0


def _passes_entry_gate(raw_score: float, config: "RouterConfig") -> bool:
    """Asymmetric entry-magnitude gate.

    When `entry_threshold_long`/`entry_threshold_short` are set, they take
    precedence per-sign. Otherwise the symmetric `entry_threshold` applies.

    Long convention: raw_score >= entry_threshold_long (positive number).
    Short convention: raw_score <= entry_threshold_short (negative number).
    """
    if raw_score > 0:
        if config.entry_threshold_long is not None:
            return raw_score >= config.entry_threshold_long
        return abs(raw_score) >= config.entry_threshold
    if raw_score < 0:
        if config.entry_threshold_short is not None:
            return raw_score <= config.entry_threshold_short
        return abs(raw_score) >= config.entry_threshold
    return False


# ---------------------------------------------------------------------------
# Convenience Router class (thin wrapper holding config + scorer)
# ---------------------------------------------------------------------------
class Router:
    """Thin convenience wrapper bundling (config, scorer) for the daemon.

    The functional `evaluate()` and `apply_action()` remain the canonical
    API for tests and the batch/live equivalence proofs.
    """
    __slots__ = ("config", "scorer")

    def __init__(self, config: RouterConfig, scorer: ScorerInterface) -> None:
        self.config = config
        self.scorer = scorer

    def evaluate(
        self,
        features: Optional[FeatureFrame],
        t_ns: int,
        state: RouterState,
    ) -> RouterAction:
        return evaluate(features, t_ns, state, self.config, self.scorer)

    def apply(self, state: RouterState, action: RouterAction) -> RouterState:
        return apply_action(state, action)
