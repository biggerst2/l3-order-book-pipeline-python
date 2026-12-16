"""Rithmic timestamp → int64 nanoseconds since UTC epoch.

Rithmic carries two distinct timestamps (per `depth_by_order.proto` and
`last_trade.proto`):

  - `ssboe` (int32 seconds since boe) + `usecs` (int32 microseconds within
    that second) — the GATEWAY-RECV stamp. Lower authority because it
    includes Rithmic-side queue delay.

  - `source_ssboe` (int32) + `source_usecs` (int32 µs)  OR  `source_nsecs`
    (int32 ns) — the MATCHING-ENGINE stamp. Spec §11 designates this as
    the canonical V5 timeline.

Field comments in the .proto files name them mutually exclusive — Rithmic
sets either `source_usecs` (µs precision) or `source_nsecs` (ns precision),
never both. We pick whichever is non-zero in this order:
    1. source_nsecs  (ns precision, preferred)
    2. source_usecs  (µs precision, fallback)
    3. (absent)      → caller falls back to ssboe/usecs or recv_ns.

All math is pure-integer (int64); no float, no datetime, no pandas.
"""
from __future__ import annotations

NS_PER_S = 1_000_000_000
NS_PER_US = 1_000


def ssboe_usecs_to_ns(ssboe: int, usecs: int = 0) -> int:
    """Convert Rithmic gateway-recv stamp (ssboe, usecs) → int64 ns.

    ssboe is "seconds since beginning of epoch" UTC; usecs is microseconds
    within ssboe (0..999_999). No bounds checking — Rithmic guarantees
    well-formed values.
    """
    return int(ssboe) * NS_PER_S + int(usecs) * NS_PER_US


def source_ts_to_ns(
    source_ssboe: int,
    source_usecs: int = 0,
    source_nsecs: int = 0,
) -> int:
    """Convert Rithmic matching-engine stamp → int64 ns (UTC).

    Per spec §11 + proto field semantics:
      - source_nsecs takes priority (ns precision) if non-zero
      - source_usecs is the fallback path (µs precision) if non-zero
      - both zero → returns source_ssboe * NS_PER_S

    The two sub-second fields are mutually exclusive in the wire protocol
    — at most one will be non-zero.
    """
    base = int(source_ssboe) * NS_PER_S
    if source_nsecs:
        return base + int(source_nsecs)
    if source_usecs:
        return base + int(source_usecs) * NS_PER_US
    return base
