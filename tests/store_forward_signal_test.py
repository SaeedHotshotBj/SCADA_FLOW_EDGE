"""Regression test: sender preserves the synthetic trigger signal marker."""

import sys
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import sender  # noqa: E402


def main():
    queued = []
    signal = {
        "PLC_ID": 8,
        "TagName": "__TRIGGER_REGISTER_118",
        "Value": 1,
        "Timestamp": "2026-12-13 08:00:00",
        "StorageType": "TRIGGER_SIGNAL",
    }

    with (
        patch.object(sender, "init_queue"),
        patch.object(sender, "_send_live_batch", return_value=True),
        patch.object(
            sender,
            "enqueue_many",
            side_effect=lambda items: queued.extend(items) or len(items),
        ),
        patch.object(sender, "mark_aggregates_queued"),
        patch.object(sender, "pending_count", return_value=1),
        patch.object(sender, "flush_queue"),
    ):
        sender.send_all([signal])

    assert len(queued) == 1
    assert queued[0]["TagName"] == "__TRIGGER_REGISTER_118"
    assert queued[0]["StorageType"] == "TRIGGER_SIGNAL"

    print("EDGE TRIGGER SIGNAL FORWARDING TESTS OK")


if __name__ == "__main__":
    main()
