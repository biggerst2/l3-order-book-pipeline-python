"""pytest conftest — make `v5` importable without an install step."""
import sys
from pathlib import Path

_WS = Path(__file__).resolve().parents[2]  # repository root
if str(_WS) not in sys.path:
    sys.path.insert(0, str(_WS))

# Also push the vendored pb2 dir; many module-level imports in v5.parser
# rely on it already being on sys.path so `import depth_by_order_pb2`
# works for synthetic test fixtures.
_PROTO_DIR = _WS / "rithmic_api" / "0.89.0.0" / "samples" / "samples.py"
if str(_PROTO_DIR) not in sys.path:
    sys.path.insert(0, str(_PROTO_DIR))
