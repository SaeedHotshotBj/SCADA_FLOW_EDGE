"""Regression tests for the Edge Store & Forward request payload."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from store_forward import rows_to_payload


def _row(tag, storage_type=None, timestamp="2026-12-07 09:00:00", period_end="2026-12-07 09:01:00"):
    return {
        "EventID": "event-1",
        "PLC_ID": 8,
        "TagName": tag,
        "Value": 12.5,
        "Timestamp": timestamp,
        "StorageType": storage_type,
        "HistoryResolution": "minute",
        "PeriodEnd": period_end,
        "FirstValue": 12.0,
        "LastValue": 13.0,
        "MinValue": 12.0,
        "MaxValue": 13.0,
        "WeightedAverage": 12.5,
        "DurationSeconds": 60,
        "SampleCount": 2,
    }


def main():
    time_payload = rows_to_payload([_row("Temperature", "TIME")])[0]
    assert time_payload["PeriodStart"] == "2026-12-07 09:00:00"
    assert time_payload["PeriodEnd"] == "2026-12-07 09:01:00"
    assert time_payload["StorageType"] == "TIME"

    legacy_time_payload = rows_to_payload(
        [_row("temperature")],
        storage_lookup={(8, "temperature"): "TIME"},
    )[0]
    assert legacy_time_payload["StorageType"] == "TIME"
    assert legacy_time_payload["PeriodStart"] == "2026-12-07 09:00:00"

    trigger_payload = rows_to_payload([_row("MotorTrigger", "TRIGGER_SIGNAL")])[0]
    assert trigger_payload["StorageType"] == "TRIGGER"

    synthetic_trigger_payload = rows_to_payload(
        [_row("__TRIGGER_REGISTER_100")]
    )[0]
    assert synthetic_trigger_payload["StorageType"] == "TRIGGER"

    # Unknown legacy records are preserved in the queue and are not assigned
    # a guessed storage type.
    unknown_payload = rows_to_payload([_row("UnmappedLegacyTag")])[0]
    assert "StorageType" not in unknown_payload

    print("STORE & FORWARD PAYLOAD TESTS OK")


if __name__ == "__main__":
    main()
