"""reconnect — WS reconnect state machine per spec §13.1.

Standalone, pure: no I/O. WireDaemon calls into ReconnectState to decide
whether the current event constitutes a gen-death / reconnect trigger and to
get the next backoff delay.

Spec §13.1 ladder:
  EOF / heartbeat-fail            -> close, mark all symbols DEGRADED, reconnect
  Single missed heartbeat         -> log, do nothing
  Three missed heartbeats         -> force-close as EOF
  Reject in retry-list            -> reconnect
  Subscription confirmation 5s    -> resend; 30s -> full reconnect
  Snapshot response timeout 10s   -> resend tid 115; 30s -> full reconnect
  DNS failure                     -> log + backoff + retry (never cache failed)

Backoff schedule (capped):  2, 4, 8, 16, 32, 60s (then stays at 60s)
"""
from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


# Heartbeat thresholds
HEARTBEAT_MISS_WARN = 1
HEARTBEAT_MISS_FORCE_CLOSE = 3

# Confirmation timeouts (ms)
SUBSCRIPTION_RESEND_MS = 5_000
SUBSCRIPTION_FULL_RECONNECT_MS = 30_000
SNAPSHOT_RESEND_MS = 10_000
SNAPSHOT_FULL_RECONNECT_MS = 30_000

# Backoff schedule (seconds)
BACKOFF_SCHEDULE = (2, 4, 8, 16, 32, 60)

# Reject codes that trigger reconnect (vs hard-fail)
RETRYABLE_REJECT_CODES = frozenset({
    "RJ_AUTH_TIMEOUT", "RJ_RETRY", "RJ_TEMPORARY", "RJ_SERVER_BUSY",
})


class ConnState(Enum):
    DISCONNECTED = "DISCONNECTED"
    CONNECTING = "CONNECTING"
    LOGGED_IN = "LOGGED_IN"
    SUBSCRIBED = "SUBSCRIBED"
    DEGRADED = "DEGRADED"  # heartbeat issues but still alive


@dataclass
class ReconnectState:
    """Pure state-machine for the WS reconnect ladder."""
    state: ConnState = ConnState.DISCONNECTED
    missed_heartbeats: int = 0
    backoff_idx: int = 0
    n_reconnects: int = 0
    last_event: str = ""
    last_event_ts_ns: int = 0
    # When we last sent a subscription / snapshot request
    pending_sub_request_ns: Optional[int] = None
    pending_snap_request_ns: Optional[int] = None
    # Per-symbol DEGRADED set
    degraded_symbols: set = field(default_factory=set)

    # ---------------------------------------------------------------
    def reset(self) -> None:
        self.state = ConnState.DISCONNECTED
        self.missed_heartbeats = 0
        self.backoff_idx = 0
        self.last_event = ""
        self.pending_sub_request_ns = None
        self.pending_snap_request_ns = None
        self.degraded_symbols.clear()

    # ---------------------------------------------------------------
    def on_heartbeat_received(self, ts_ns: int) -> None:
        self.missed_heartbeats = 0
        self.last_event = "HEARTBEAT"
        self.last_event_ts_ns = ts_ns

    # ---------------------------------------------------------------
    def on_heartbeat_missed(self, ts_ns: int) -> str:
        """Return action: 'OK' | 'WARN' | 'FORCE_CLOSE'."""
        self.missed_heartbeats += 1
        self.last_event = "HEARTBEAT_MISS"
        self.last_event_ts_ns = ts_ns
        if self.missed_heartbeats >= HEARTBEAT_MISS_FORCE_CLOSE:
            return "FORCE_CLOSE"
        if self.missed_heartbeats >= HEARTBEAT_MISS_WARN:
            return "WARN"
        return "OK"

    # ---------------------------------------------------------------
    def on_eof(self, ts_ns: int, symbols: Optional[set] = None) -> None:
        """Mark all (or given) symbols DEGRADED; flip to DISCONNECTED."""
        self.state = ConnState.DISCONNECTED
        self.last_event = "EOF"
        self.last_event_ts_ns = ts_ns
        if symbols is not None:
            self.degraded_symbols |= symbols

    # ---------------------------------------------------------------
    def on_reject(self, code: str, ts_ns: int) -> str:
        """Return action: 'RECONNECT' | 'HARD_FAIL'."""
        self.last_event = f"REJECT:{code}"
        self.last_event_ts_ns = ts_ns
        if code in RETRYABLE_REJECT_CODES:
            return "RECONNECT"
        return "HARD_FAIL"

    # ---------------------------------------------------------------
    def on_subscription_sent(self, ts_ns: int) -> None:
        self.pending_sub_request_ns = ts_ns

    def on_subscription_confirmed(self, ts_ns: int) -> None:
        self.pending_sub_request_ns = None
        self.state = ConnState.SUBSCRIBED
        # Successful subscription clears the backoff
        self.backoff_idx = 0

    def check_subscription_timeout(self, now_ns: int) -> str:
        """Return: 'OK' | 'RESEND' | 'FULL_RECONNECT'."""
        if self.pending_sub_request_ns is None:
            return "OK"
        elapsed_ms = (now_ns - self.pending_sub_request_ns) / 1e6
        if elapsed_ms >= SUBSCRIPTION_FULL_RECONNECT_MS:
            return "FULL_RECONNECT"
        if elapsed_ms >= SUBSCRIPTION_RESEND_MS:
            return "RESEND"
        return "OK"

    # ---------------------------------------------------------------
    def on_snapshot_sent(self, ts_ns: int) -> None:
        self.pending_snap_request_ns = ts_ns

    def on_snapshot_received(self, ts_ns: int) -> None:
        self.pending_snap_request_ns = None

    def check_snapshot_timeout(self, now_ns: int) -> str:
        """Return: 'OK' | 'RESEND' | 'FULL_RECONNECT'."""
        if self.pending_snap_request_ns is None:
            return "OK"
        elapsed_ms = (now_ns - self.pending_snap_request_ns) / 1e6
        if elapsed_ms >= SNAPSHOT_FULL_RECONNECT_MS:
            return "FULL_RECONNECT"
        if elapsed_ms >= SNAPSHOT_RESEND_MS:
            return "RESEND"
        return "OK"

    # ---------------------------------------------------------------
    def next_backoff_seconds(self) -> int:
        """Advance backoff ladder and return delay."""
        delay = BACKOFF_SCHEDULE[min(self.backoff_idx, len(BACKOFF_SCHEDULE) - 1)]
        self.backoff_idx += 1
        return int(delay)

    def reset_backoff(self) -> None:
        self.backoff_idx = 0

    # ---------------------------------------------------------------
    def begin_reconnect(self) -> None:
        self.state = ConnState.CONNECTING
        self.n_reconnects += 1
        self.missed_heartbeats = 0
        self.pending_sub_request_ns = None
        self.pending_snap_request_ns = None
