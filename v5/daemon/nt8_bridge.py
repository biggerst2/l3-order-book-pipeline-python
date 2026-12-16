"""nt8_bridge — NT8 output channel.

For Phase 0 chunk 6b: STUB implementation. Writes RouterAction events to
a newline-delimited JSON log file. Phase 1+ wires this to the real NT8
TCP bridge (port 5556 by convention, JSON-per-line, matching
scripts/mbo_direction_signal_server.py).

The stub preserves the exact wire-payload shape that the real bridge would
emit. Swapping to live is then a one-line change in `send()`.
"""
from __future__ import annotations

import json
import threading
from dataclasses import asdict
from pathlib import Path
from typing import Any, Optional

from v5.exec.router_core import RouterAction


# Mapping RouterAction.kind -> NT8 action verb
_KIND_TO_VERB = {
    "ENTRY": "enter",
    "EXIT": "exit",
    "FLIP": "flip",
    "HOLD": "idle",
    "GATED": "idle",
}


def router_action_to_nt8_payload(
    action: RouterAction,
    *,
    symbol: str,
    contracts: int = 1,
    extra: Optional[dict] = None,
) -> dict[str, Any]:
    """Translate RouterAction -> NT8 JSON payload.

    Matches the existing live signal-server contract:
        action: "enter" / "exit" / "flip" / "idle"
        side:   "buy" / "sell" / null
        contracts: int
        symbol: str
        score: float
        gated_reason: str
        ts_ns: int
    """
    verb = _KIND_TO_VERB.get(action.kind, "idle")
    side = None
    if verb in ("enter", "flip"):
        side = "buy" if action.direction > 0 else "sell"
    elif verb == "exit":
        # `action.direction` for EXIT is -position, so "buy" closes a short
        side = "buy" if action.direction > 0 else "sell"
    payload = {
        "action": verb,
        "side": side,
        "contracts": int(contracts) if verb != "idle" else 0,
        "symbol": symbol,
        "score": float(action.score),
        "gated_reason": str(action.gated_reason or ""),
        "kind": action.kind,
        "direction": int(action.direction),
        "ts_ns": int(action.t_ns),
    }
    if extra:
        payload.update(extra)
    return payload


class Nt8BridgeStub:
    """Threadsafe newline-delimited-JSON file writer for RouterActions.

    Phase 0 only — Phase 1 replaces this with a real TCP server matching
    the existing v4_streaming_wrapper / mbo_direction_signal_server protocol.
    """

    __slots__ = ("_path", "_fh", "_lock", "_n_sent", "_symbol", "_emit_idle")

    def __init__(
        self,
        log_path: Path,
        *,
        symbol: str = "NQM6",
        emit_idle: bool = False,
    ):
        log_path = Path(log_path)
        log_path.parent.mkdir(parents=True, exist_ok=True)
        self._path = log_path
        self._fh = open(log_path, "a", encoding="utf-8", buffering=1)  # line-buffered
        self._lock = threading.Lock()
        self._n_sent = 0
        self._symbol = symbol
        self._emit_idle = bool(emit_idle)

    # ---------------------------------------------------------------
    @property
    def log_path(self) -> Path:
        return self._path

    @property
    def n_sent(self) -> int:
        return self._n_sent

    # ---------------------------------------------------------------
    def send(self, action: RouterAction, *, contracts: int = 1, extra: Optional[dict] = None) -> None:
        """Translate + persist one RouterAction.

        By default skips HOLD/GATED to keep the log focused; set emit_idle=True
        to record every poll tick.
        """
        if not self._emit_idle and action.kind in ("HOLD", "GATED"):
            return
        payload = router_action_to_nt8_payload(
            action, symbol=self._symbol, contracts=contracts, extra=extra,
        )
        line = json.dumps(payload, separators=(",", ":"))
        with self._lock:
            self._fh.write(line + "\n")
            self._n_sent += 1

    # ---------------------------------------------------------------
    def close(self) -> None:
        with self._lock:
            try:
                self._fh.flush()
                self._fh.close()
            except Exception:  # noqa: BLE001
                pass

    def __enter__(self) -> "Nt8BridgeStub":
        return self

    def __exit__(self, *args) -> None:
        self.close()
