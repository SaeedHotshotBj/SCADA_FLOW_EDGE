"""Verify SQLite failures do not discard LIVE values read in the same scan."""

import sqlite3
import sys
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import plc_parallel  # noqa: E402


def main():
    plc_config = {
        "plc_id": 8,
        "slave": 1,
        "communication_timeout": 10.0,
    }
    mappings = [
        {
            "plc_id": 8,
            "storage": "LIVE",
            "register": 100,
            "name": "LiveTag",
            "live_interval": 1.0,
            "interval": 1.0,
            "datatype": "INT",
            "scale": 1,
        },
        {
            "plc_id": 8,
            "storage": "TIME",
            "register": 101,
            "name": "TimeTag",
            "history_resolution": "minute",
            "interval": 1.0,
            "datatype": "INT",
            "scale": 1,
        },
    ]

    with (
        patch.object(plc_parallel._plc, "get_client", return_value=object()),
        patch.object(plc_parallel._plc, "tag_is_due", return_value=True),
        patch.object(plc_parallel._plc, "schedule_next"),
        patch.object(plc_parallel._plc, "read_register", side_effect=[25, 30]),
        patch.object(
            plc_parallel._plc.edge_data,
            "record_time_sample",
            side_effect=sqlite3.OperationalError("database is locked"),
        ),
    ):
        result = plc_parallel._read_one_plc(plc_config, mappings, now=1.0)

    assert len(result) == 2, result
    assert result[0]["StorageType"] == "LIVE"
    assert result[0]["TagName"] == "LiveTag"
    assert result[1]["StorageType"] == "TIME"
    assert result[1]["TagName"] == "TimeTag"

    print("EDGE LIVE PRESERVATION TEST OK")


if __name__ == "__main__":
    main()
