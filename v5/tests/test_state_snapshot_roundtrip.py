"""StateSnapshot writes + loads round-trips correctly."""
from __future__ import annotations

import time
from pathlib import Path

from v5.daemon.state_snapshot import StateSnapshot
from v5.exec.router_core import RouterState


def test_snapshot_creates_file_and_latest_returns_it(tmp_path: Path):
    snap = StateSnapshot(tmp_path, interval_s=0.0)  # always allow
    state = RouterState(position=1, t_entry_ns=12345, last_direction=1)
    path = snap.snapshot(router_state=state, extra={"hello": "world"})
    assert path.exists()
    loaded = snap.latest()
    assert loaded is not None
    assert loaded["router_state"]["position"] == 1
    assert loaded["router_state"]["t_entry_ns"] == 12345
    assert loaded["extra"]["hello"] == "world"


def test_snapshot_latest_picks_newest(tmp_path: Path):
    snap = StateSnapshot(tmp_path, interval_s=0.0)
    snap.snapshot(router_state=RouterState(position=1))
    time.sleep(0.01)
    snap.snapshot(router_state=RouterState(position=-1))
    loaded = snap.latest()
    assert loaded["router_state"]["position"] == -1


def test_snapshot_latest_none_on_empty_dir(tmp_path: Path):
    snap = StateSnapshot(tmp_path)
    assert snap.latest() is None
    assert snap.list_snapshots() == []


def test_snapshot_maybe_skips_within_interval(tmp_path: Path):
    snap = StateSnapshot(tmp_path, interval_s=1000.0)  # huge gap
    p1 = snap.snapshot(router_state=RouterState())
    p2 = snap.maybe_snapshot(router_state=RouterState())  # should skip
    assert p1.exists()
    assert p2 is None


def test_snapshot_prune(tmp_path: Path):
    snap = StateSnapshot(tmp_path, interval_s=0.0)
    # Use unique ts to ensure distinct filenames
    import os
    for i in range(5):
        snap.snapshot(router_state=RouterState(position=i % 2))
        # Force unique-ms ts even on fast Windows clocks
        time.sleep(0.005)
    assert len(snap.list_snapshots()) == 5
    deleted = snap.prune(keep_n=2)
    assert deleted == 3
    assert len(snap.list_snapshots()) == 2


def test_snapshot_with_dataclass_book_state(tmp_path: Path):
    """Confirm dataclass / dict / list fields all serialize cleanly."""
    snap = StateSnapshot(tmp_path, interval_s=0.0)
    book_state = [(80000, 10, "B"), (80001, 12, "A")]
    snap.snapshot(router_state=RouterState(), book_state=book_state)
    loaded = snap.latest()
    assert loaded["book_state"] == [[80000, 10, "B"], [80001, 12, "A"]]
