"""Regression test: rejected legacy queue items must not block new data."""

import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import config  # noqa: E402
import store_forward  # noqa: E402


def main():
    old_path_exists = hasattr(config, "STORE_FORWARD_DB")
    old_path = getattr(config, "STORE_FORWARD_DB", None)
    old_initialized = store_forward._INITIALIZED

    try:
        with tempfile.TemporaryDirectory() as directory:
            config.STORE_FORWARD_DB = str(Path(directory) / "queue-test.db")
            store_forward._INITIALIZED = False
            store_forward.init_queue()

            added = store_forward.enqueue_many([
                {
                    "PLC_ID": 8,
                    "TagName": "LegacyBadTag",
                    "Value": 1,
                    "Timestamp": "2026-12-13 08:00:00",
                    "StorageType": None,
                },
                {
                    "PLC_ID": 8,
                    "TagName": "B3",
                    "Value": 1,
                    "Timestamp": "2026-12-13 08:00:01",
                    "StorageType": "TRIGGER",
                },
                {
                    "PLC_ID": 8,
                    "TagName": "__TRIGGER_REGISTER_118",
                    "Value": 1,
                    "Timestamp": "2026-12-13 08:00:01",
                    "StorageType": "TRIGGER_SIGNAL",
                },
            ])
            assert added == 3

            initial = store_forward.get_batch(10)
            assert len(initial) == 3
            rejected_id = initial[0]["EventID"]
            retained_ids = [item["EventID"] for item in initial[1:]]

            quarantined = store_forward.quarantine_rejected([
                {
                    "EventID": rejected_id,
                    "Error": "StorageType must be TIME or TRIGGER for Store & Forward",
                }
            ])
            assert quarantined == 1

            active = store_forward.get_batch(10)
            assert [item["EventID"] for item in active] == retained_ids
            assert store_forward.pending_count() == 2
            assert store_forward.quarantined_count() == 1

            conn = store_forward._connect()
            try:
                row = conn.execute(
                    "SELECT Quarantined, LastError, RejectedAt "
                    "FROM StoreForwardQueue WHERE EventID=?",
                    (rejected_id,),
                ).fetchone()
            finally:
                conn.close()

            assert row is not None
            assert row["Quarantined"] == 1
            assert "StorageType must be TIME or TRIGGER" in row["LastError"]
            assert row["RejectedAt"]

    finally:
        if old_path_exists:
            config.STORE_FORWARD_DB = old_path
        elif hasattr(config, "STORE_FORWARD_DB"):
            delattr(config, "STORE_FORWARD_DB")
        store_forward._INITIALIZED = old_initialized

    print("STORE & FORWARD QUARANTINE TESTS OK")


if __name__ == "__main__":
    main()
