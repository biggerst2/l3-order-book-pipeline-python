"""main — WireDaemon: the WebSocket I/O side of the V5 daemon.

PHASE 0 STATUS: SCAFFOLDED. Real WS connection is Phase 1.

WireDaemon owns the single I/O side-effect point — the Rithmic WS connection.
Everything downstream (parser, sequencer, translator, book, features, exec)
is pure-functional and identical to the batch / determinism-gate code path.

Per-frame flow:
    raw bytes from WS
        -> append to .pb.zst audit log (raw frame, recv_ns)
        -> feed to ReplayHarness.feed_blob() in streaming mode
        -> ReplayHarness fires mbo_msg_callback + feature_frame_callback
        -> feature_frame_callback pushes into FeatureSourceLive

Independently, a DecisionPollLoop at 100ms cadence:
    polls FeatureSourceLive
    -> Router.evaluate
    -> SafetyBrakeManager.apply_to_router
    -> nt8_bridge.send

Reconnect ladder + heartbeat monitor in v5.daemon.reconnect.

Phase 0 chunk 6b ships the class shell + connect/login/subscribe stubs;
real WS wiring (async_rithmic / websockets) is Phase 1.
"""
from __future__ import annotations

import asyncio
import logging
import os
import struct
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Optional

from v5.daemon.reconnect import ReconnectState
from v5.daemon.telemetry import TelemetrySink


# Audit-log frame magic + version (matches scripts/rithmic_mbo_capture_daemon.py)
AUDIT_FRAME_MAGIC = b"RMB0"
AUDIT_STREAM_MAGIC = b"RMBSTRM\x00"
AUDIT_HEADER_VERSION = 1


@dataclass
class WireDaemonConfig:
    """Configuration for the live WS daemon."""
    credentials_path: Path
    symbol_label: str = "NQM6"
    exchange: str = "CME"
    market_data_types: tuple = ("LAST_TRADE", "BBO", "ORDER_BOOK")
    heartbeat_interval_s: float = 5.0
    subscription_confirm_timeout_s: float = 30.0
    snapshot_response_timeout_s: float = 30.0
    poll_interval_ns: int = 100_000_000  # 100ms decision-poll cadence


class WireDaemon:
    """The WebSocket client. Single I/O side-effect point of the V5 daemon.

    PHASE 0 SCAFFOLD: connect/login/subscribe are stubbed. `run()` raises
    NotImplementedError. The on_frame() dispatcher is implemented for unit
    testing — real wire bytes can be fed to it in offline tests.
    """

    def __init__(
        self,
        config: WireDaemonConfig,
        *,
        telemetry: TelemetrySink,
        frame_log_path: Path,
        on_frame_callback: Optional[Callable[[bytes, int], None]] = None,
    ):
        self.config = config
        self.telemetry = telemetry
        self.frame_log_path = Path(frame_log_path)
        self.frame_log_path.parent.mkdir(parents=True, exist_ok=True)
        # Append-only — never overwrite an existing audit log
        self._frame_log_fh = open(self.frame_log_path, "ab", buffering=0)
        self.reconnect = ReconnectState()
        self._on_frame_external = on_frame_callback
        self._stop = asyncio.Event() if asyncio.get_event_loop_policy() else None
        self._log = logging.getLogger(f"v5.daemon.WireDaemon[{config.symbol_label}]")

    # ------------------------------------------------------------------
    async def run(self) -> None:
        """Main loop. PHASE 1 — not implemented for chunk 6b."""
        raise NotImplementedError(
            "WireDaemon.run() requires live websocket wiring (Phase 1). "
            "Chunk 6b ships connect/login/subscribe stubs + on_frame() dispatcher "
            "validated via offline orchestrator (see v5.daemon.Orchestrator)."
        )

    # ------------------------------------------------------------------
    async def _connect_with_backoff(self) -> None:
        """Reconnect ladder per §13.1.

        STUB — Phase 1 implementation. Documents the contract.
        """
        delay = self.reconnect.next_backoff_seconds()
        self.telemetry.emit(
            "wire_daemon", "backoff",
            ts_ns=_now_ns(),
            detail={"delay_s": delay, "attempt": self.reconnect.n_reconnects},
        )
        await asyncio.sleep(delay)
        self.reconnect.begin_reconnect()

    # ------------------------------------------------------------------
    async def _login(self) -> None:
        """Auth handshake — Phase 1 stub."""
        raise NotImplementedError("Phase 1 — needs Rithmic credentials.")

    # ------------------------------------------------------------------
    async def _subscribe(self) -> None:
        """Subscribe to tid 113 (market data), tid 117 (DBO), tid 115 (snapshot).
        Phase 1 stub."""
        raise NotImplementedError("Phase 1 — needs WS connection.")

    # ------------------------------------------------------------------
    def on_frame(self, raw_bytes: bytes, tid: int, recv_ns: int) -> None:
        """Per-frame handler. Public for offline unit testing.

        1. Append raw frame to .pb.zst-format audit log (RMB0 framing)
        2. Forward to external callback (orchestrator's feed_blob)
        """
        self._append_audit_frame(raw_bytes, tid, recv_ns)
        if self._on_frame_external is not None:
            try:
                self._on_frame_external(raw_bytes, recv_ns)
            except Exception as exc:  # noqa: BLE001
                self.telemetry.emit(
                    "wire_daemon", "on_frame_callback_error",
                    ts_ns=recv_ns,
                    detail={"err": repr(exc)},
                )

    # ------------------------------------------------------------------
    def _append_audit_frame(self, payload: bytes, tid: int, recv_ns: int) -> None:
        """Write RMB0 + recv_ns + tid + len + payload to the audit log."""
        header = AUDIT_FRAME_MAGIC + struct.pack("<QII", recv_ns, tid, len(payload))
        self._frame_log_fh.write(header)
        self._frame_log_fh.write(payload)
        # Don't fsync per-frame; let OS buffer
        # On clean shutdown, close() flushes.

    # ------------------------------------------------------------------
    def close(self) -> None:
        try:
            self._frame_log_fh.flush()
            self._frame_log_fh.close()
        except Exception:  # noqa: BLE001
            pass


def _now_ns() -> int:
    import time
    return time.time_ns()
