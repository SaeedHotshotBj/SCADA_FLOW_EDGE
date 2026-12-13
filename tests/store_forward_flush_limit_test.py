"""Regression test: queue draining must yield to the PLC acquisition loop."""

import sys
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import sender  # noqa: E402


def main():
    fake_batch = [{"EventID": "event-1"}]
    with (
        patch.object(sender, "get_batch", return_value=fake_batch) as get_batch,
        patch.object(sender, "_send_batch", return_value=True) as send_batch,
    ):
        assert sender.flush_queue() is True

    assert get_batch.call_count == sender.MAX_BATCHES_PER_FLUSH
    assert send_batch.call_count == sender.MAX_BATCHES_PER_FLUSH
    assert sender.MAX_BATCHES_PER_FLUSH == 1

    print("EDGE STORE & FORWARD FLUSH LIMIT TESTS OK")


if __name__ == "__main__":
    main()
