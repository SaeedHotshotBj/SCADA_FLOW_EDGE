"""Exercise concurrent historian and Store & Forward writes."""

import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import config  # noqa: E402
import edge_data  # noqa: E402
import store_forward  # noqa: E402
from db_lock import DB_LOCK  # noqa: E402


def main():
    assert edge_data._LOCK is DB_LOCK
    assert store_forward._LOCK is DB_LOCK

    with tempfile.TemporaryDirectory() as temp_dir:
        config.STORE_FORWARD_DB = str(Path(temp_dir) / "edge-test.sqlite3")
        edge_data._INITIALIZED = False
        store_forward._INITIALIZED = False

        store_forward.init_queue()
        edge_data.init_edge_data()

        start = datetime(2026, 1, 1, 10, 0, 0)

        def write_queue():
            for index in range(80):
                timestamp = (start + timedelta(seconds=index)).strftime(
                    "%Y-%m-%d %H:%M:%S"
                )
                store_forward.enqueue_many([{
                    "PLC_ID": 8,
                    "TagName": "TriggerTest",
                    "Value": index,
                    "Timestamp": timestamp,
                    "StorageType": "TRIGGER",
                }])

        def write_history():
            for index in range(80):
                timestamp = (start + timedelta(seconds=index)).strftime(
                    "%Y-%m-%d %H:%M:%S"
                )
                edge_data.record_time_sample(
                    8,
                    "TemperatureTest",
                    index,
                    timestamp,
                    "minute",
                )

        with ThreadPoolExecutor(max_workers=2) as executor:
            queue_future = executor.submit(write_queue)
            history_future = executor.submit(write_history)
            queue_future.result()
            history_future.result()

        assert store_forward.pending_count() == 80

        with DB_LOCK:
            conn = edge_data._connect()
            try:
                count = conn.execute(
                    "SELECT COUNT(*) FROM PLC_Data WHERE TagName=?",
                    ("TemperatureTest",),
                ).fetchone()[0]
            finally:
                conn.close()

        assert count == 80, f"Expected 80 historian rows, got {count}"

    print("EDGE SQLITE CONCURRENCY TEST OK")


if __name__ == "__main__":
    main()
