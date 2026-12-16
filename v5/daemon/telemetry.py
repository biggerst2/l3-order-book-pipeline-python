"""telemetry — daemon-side telemetry sink.

Routes emit() calls from translator/book/exec into:
  - a rotating-file log (RotatingFileHandler, configurable max_bytes/backup_count)
  - in-memory counters keyed (source, kind)
  - rollover metrics for §19 rollback triggers:
        hourly_realized_pnl, trade_count_hour, mean_fill_slippage,
        bbo_cross_rate, nan_feature_rate

The sink is the single sink-of-truth for daemon observability. SafetyBrakeManager
reads `metrics_snapshot()` periodically.

Pure-functional contract for callers: emit(source, kind, ts_ns, detail) returns
None and never raises (errors are caught and counted).
"""
from __future__ import annotations

import json
import logging
import logging.handlers
import threading
import time
from collections import Counter, defaultdict, deque
from pathlib import Path
from typing import Any, Optional


# Rolling window for derived metrics (mean_fill_slippage etc.)
_DEFAULT_ROLLING_WINDOW = 1000


class TelemetrySink:
    """Threadsafe, low-overhead telemetry sink.

    Logs every emit() to a rotating file (NDJSON-per-line) and increments
    counters. Provides metrics_snapshot() for SafetyBrakeManager / monitoring.
    """

    __slots__ = (
        "_log_path", "_logger", "_lock", "_counters", "_pnl_realized_total",
        "_pnl_hour_buckets", "_trade_count_hour_buckets",
        "_fill_slippages", "_bbo_cross_events", "_bbo_total_events",
        "_nan_feature_events", "_total_feature_events",
        "_emit_errors", "_started_at_ns",
    )

    def __init__(
        self,
        log_path: Path,
        *,
        max_bytes: int = 100_000_000,
        backup_count: int = 10,
    ):
        log_path = Path(log_path)
        log_path.parent.mkdir(parents=True, exist_ok=True)
        self._log_path = log_path

        # Dedicated logger to avoid polluting root
        logger = logging.getLogger(f"v5.daemon.telemetry.{id(self)}")
        logger.setLevel(logging.INFO)
        logger.propagate = False
        # Clean handlers (re-init for tests)
        for h in list(logger.handlers):
            logger.removeHandler(h)
        handler = logging.handlers.RotatingFileHandler(
            str(log_path),
            maxBytes=int(max_bytes),
            backupCount=int(backup_count),
            encoding="utf-8",
        )
        handler.setFormatter(logging.Formatter("%(message)s"))
        logger.addHandler(handler)
        self._logger = logger

        self._lock = threading.Lock()
        self._counters: Counter = Counter()
        self._pnl_realized_total: float = 0.0
        # hour bucket -> pnl_realized (epoch hours from started_at)
        self._pnl_hour_buckets: dict[int, float] = defaultdict(float)
        self._trade_count_hour_buckets: dict[int, int] = defaultdict(int)
        self._fill_slippages: deque = deque(maxlen=_DEFAULT_ROLLING_WINDOW)
        self._bbo_cross_events: int = 0
        self._bbo_total_events: int = 0
        self._nan_feature_events: int = 0
        self._total_feature_events: int = 0
        self._emit_errors: int = 0
        self._started_at_ns: int = time.time_ns()

    # ----------------------------------------------------------------------
    @property
    def log_path(self) -> Path:
        return self._log_path

    # ----------------------------------------------------------------------
    def emit(self, source: str, kind: str, ts_ns: int, detail: Optional[dict] = None) -> None:
        """Record one telemetry event. Never raises."""
        if detail is None:
            detail = {}
        try:
            with self._lock:
                self._counters[(source, kind)] += 1
                self._update_derived(source, kind, ts_ns, detail)
            record = {
                "source": source,
                "kind": kind,
                "ts_ns": int(ts_ns),
                "detail": detail,
            }
            self._logger.info(json.dumps(record, separators=(",", ":"), default=str))
        except Exception:  # noqa: BLE001 — telemetry must never crash caller
            with self._lock:
                self._emit_errors += 1

    # ----------------------------------------------------------------------
    def _update_derived(self, source: str, kind: str, ts_ns: int, detail: dict) -> None:
        """Internal: update derived rollover metrics. Holds _lock."""
        if kind == "fill" and "pnl_realized" in detail:
            pnl = float(detail.get("pnl_realized", 0.0))
            self._pnl_realized_total += pnl
            hour = (int(ts_ns) - self._started_at_ns) // 3_600_000_000_000
            self._pnl_hour_buckets[hour] += pnl
            self._trade_count_hour_buckets[hour] += 1
            if "slippage_ticks" in detail:
                self._fill_slippages.append(float(detail["slippage_ticks"]))
        elif kind == "bbo_update":
            self._bbo_total_events += 1
            if bool(detail.get("crossed", False)):
                self._bbo_cross_events += 1
        elif kind == "feature_frame":
            self._total_feature_events += 1
            if bool(detail.get("has_nan", False)):
                self._nan_feature_events += 1

    # ----------------------------------------------------------------------
    def metrics_snapshot(self) -> dict[str, Any]:
        """Return snapshot of all derived metrics + counters.

        Format suitable for SafetyBrakeManager.check() and external monitoring.
        """
        with self._lock:
            now_ns = time.time_ns()
            current_hour = (now_ns - self._started_at_ns) // 3_600_000_000_000
            hourly_pnl = float(self._pnl_hour_buckets.get(current_hour, 0.0))
            trade_count_hour = int(self._trade_count_hour_buckets.get(current_hour, 0))
            mean_fill_slip = (
                float(sum(self._fill_slippages) / len(self._fill_slippages))
                if self._fill_slippages else 0.0
            )
            bbo_cross_rate = (
                float(self._bbo_cross_events / self._bbo_total_events)
                if self._bbo_total_events > 0 else 0.0
            )
            nan_feature_rate = (
                float(self._nan_feature_events / self._total_feature_events)
                if self._total_feature_events > 0 else 0.0
            )
            return {
                "pnl_realized_total": self._pnl_realized_total,
                "pnl_realized_hour": hourly_pnl,
                "trade_count_hour": trade_count_hour,
                "mean_fill_slippage_ticks": mean_fill_slip,
                "bbo_cross_rate": bbo_cross_rate,
                "nan_feature_rate": nan_feature_rate,
                "counters": {
                    f"{src}/{knd}": int(cnt)
                    for (src, knd), cnt in self._counters.items()
                },
                "emit_errors": int(self._emit_errors),
                "uptime_s": float((now_ns - self._started_at_ns) / 1e9),
            }

    # ----------------------------------------------------------------------
    def close(self) -> None:
        """Flush + close all handlers. Idempotent."""
        for h in list(self._logger.handlers):
            try:
                h.flush()
                h.close()
            except Exception:  # noqa: BLE001
                pass
            self._logger.removeHandler(h)


# ---------------------------------------------------------------------------
class NullTelemetrySink:
    """No-op sink for tests and pure-functional paths."""
    __slots__ = ()

    def emit(self, source: str, kind: str, ts_ns: int, detail: Optional[dict] = None) -> None:
        pass

    def metrics_snapshot(self) -> dict[str, Any]:
        return {
            "pnl_realized_total": 0.0,
            "pnl_realized_hour": 0.0,
            "trade_count_hour": 0,
            "mean_fill_slippage_ticks": 0.0,
            "bbo_cross_rate": 0.0,
            "nan_feature_rate": 0.0,
            "counters": {},
            "emit_errors": 0,
            "uptime_s": 0.0,
        }

    def close(self) -> None:
        pass
