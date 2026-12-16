"""V5 parser — Rithmic WS envelope + protobuf dispatch.

Public surface:
    V5IRMsg                       — normalized intermediate representation (dataclass)
    TELEMETRY_UNKNOWN_TID         — telemetry record type for unmapped templates
    dispatch_payload(tid, payload, recv_ns)
                                  — parse a single payload → V5IRMsg or telemetry
    iter_envelope(blob)           — generator: yields (tid, payload, recv_ns)
                                    from a decompressed Rithmic capture blob,
                                    handling session-header + mid-stream restart.
"""

from .proto_dispatch import (  # noqa: F401
    V5IRMsg,
    TelemetryRecord,
    TEMPLATE_DISPATCH,
    dispatch_payload,
)
from .envelope import iter_envelope  # noqa: F401
