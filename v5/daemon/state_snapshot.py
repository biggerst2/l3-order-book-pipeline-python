"""state_snapshot — periodic daemon-state checkpoint for restart recovery.

Every `interval_s` seconds, dump a snapshot of:
  - RouterState (position, t_entry, etc.)
  - L3Book final state (compact sorted-orders list)
  - TimeSync calibration samples
  - SafetyBrake counters

On daemon restart, the orchestrator may:
  - Load the latest snapshot via `latest()`
  - Replay the raw .pb.zst frame log to advance state from snapshot ts
    to current wall-clock

Snapshots are JSON for forward-compatibility. File format:
    {snapshot_dir}/snapshot_{epoch_ms:013d}.json

`snapshot(...)` is synchronous + atomic (write to .tmp then rename).
`latest()` returns the most recent valid snapshot dict or None.

Snapshot bootstrap mode is RECONCILE per chunk-2 spec confirmation.
"""
from __future__ import annotations

import json
import os
import time
from dataclasses import asdict, is_dataclass
from pathlib import Path
from typing import Any, Optional


class StateSnapshot:
    """Filesystem-backed periodic snapshot."""

    __slots__ = ("_dir", "_interval_s", "_last_snap_ns")

    def __init__(self, dir_path: Path, *, interval_s: float = 60.0):
        self._dir = Path(dir_path)
        self._dir.mkdir(parents=True, exist_ok=True)
        self._interval_s = float(interval_s)
        self._last_snap_ns = 0

    # ---------------------------------------------------------------
    @property
    def dir(self) -> Path:
        return self._dir

    @property
    def interval_s(self) -> float:
        return self._interval_s

    # ---------------------------------------------------------------
    def maybe_snapshot(self, **kwargs) -> Optional[Path]:
        """Take snapshot if interval elapsed; else None."""
        now_ns = time.time_ns()
        if (now_ns - self._last_snap_ns) < int(self._interval_s * 1e9):
            return None
        return self.snapshot(**kwargs)

    # ---------------------------------------------------------------
    def snapshot(
        self,
        *,
        router_state: Any = None,
        book_state: Any = None,
        time_sync: Any = None,
        brake: Any = None,
        extra: Optional[dict] = None,
    ) -> Path:
        """Atomic write of one snapshot. Returns path."""
        snap = {
            "schema_version": 1,
            "ts_ns": int(time.time_ns()),
            "router_state": _to_jsonable(router_state),
            "book_state": _to_jsonable(book_state),
            "time_sync": _to_jsonable(time_sync),
            "brake": _to_jsonable(brake),
            "extra": _to_jsonable(extra or {}),
        }
        epoch_ms = snap["ts_ns"] // 1_000_000
        target = self._dir / f"snapshot_{epoch_ms:013d}.json"
        tmp = target.with_suffix(target.suffix + ".tmp")
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(snap, fh, separators=(",", ":"), default=str)
        os.replace(tmp, target)
        self._last_snap_ns = snap["ts_ns"]
        return target

    # ---------------------------------------------------------------
    def latest(self) -> Optional[dict]:
        """Return most recent snapshot dict, or None if none exist."""
        files = sorted(self._dir.glob("snapshot_*.json"))
        if not files:
            return None
        # Try from newest to oldest until one parses
        for f in reversed(files):
            try:
                return json.loads(f.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                continue
        return None

    # ---------------------------------------------------------------
    def list_snapshots(self) -> list[Path]:
        return sorted(self._dir.glob("snapshot_*.json"))

    # ---------------------------------------------------------------
    def prune(self, keep_n: int = 20) -> int:
        """Delete all but the most recent `keep_n` snapshots. Returns deleted count."""
        files = sorted(self._dir.glob("snapshot_*.json"))
        if len(files) <= keep_n:
            return 0
        to_delete = files[:-keep_n]
        n = 0
        for f in to_delete:
            try:
                f.unlink()
                n += 1
            except OSError:
                pass
        return n


# ---------------------------------------------------------------------------
def _to_jsonable(obj: Any) -> Any:
    """Best-effort: convert dataclasses / sequences / primitives to JSON-safe."""
    if obj is None:
        return None
    if isinstance(obj, (str, int, float, bool)):
        return obj
    if isinstance(obj, dict):
        return {str(k): _to_jsonable(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_to_jsonable(v) for v in obj]
    if is_dataclass(obj):
        return _to_jsonable(asdict(obj))
    # Fallback: best-effort __dict__ or repr
    if hasattr(obj, "__dict__"):
        return _to_jsonable({k: v for k, v in vars(obj).items()
                             if not k.startswith("_")})
    return str(obj)
