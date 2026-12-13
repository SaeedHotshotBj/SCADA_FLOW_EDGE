"""Smoke-test Edge startup imports without connecting to a PLC or VPS."""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from pymodbus.client import ModbusTcpClient  # noqa: E402
import app  # noqa: E402
from plc_parallel import read_all  # noqa: E402


assert ModbusTcpClient is not None
assert callable(app.plc_loop)
assert callable(read_all)

print("EDGE RUNTIME IMPORT SMOKE TEST OK")
