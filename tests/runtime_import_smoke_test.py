"""Smoke-test Edge startup imports and shared database locking."""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from db_lock import DB_LOCK  # noqa: E402
import app  # noqa: E402
import config  # noqa: E402
import edge_data  # noqa: E402
import store_forward  # noqa: E402
from plc_parallel import read_all  # noqa: E402
from pymodbus.client import ModbusTcpClient  # noqa: E402


assert ModbusTcpClient is not None
assert callable(app.plc_loop)
assert callable(read_all)
assert config.PLC_ID == 8
assert store_forward._LOCK is DB_LOCK
assert edge_data._LOCK is DB_LOCK

print("EDGE RUNTIME IMPORT SMOKE TEST OK")
