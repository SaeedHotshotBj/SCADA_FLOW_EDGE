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
    assert legacy_time_payload["HistoryResolution"] == "minute"

    inferred_legacy_time_payload = rows_to_payload(
        [_row("Temperature", None, period_end=None)],
        storage_lookup={(8, "temperature"): "TIME"},
        resolution_lookup={(8, "temperature"): "minute"},
    )[0]
    assert inferred_legacy_time_payload["StorageType"] == "TIME"
    assert inferred_legacy_time_payload["HistoryResolution"] == "minute"
    assert inferred_legacy_time_payload["PeriodStart"] == "2026-12-07 09:00:00"
    assert inferred_legacy_time_payload["PeriodEnd"] == "2026-12-07 09:01:00"

    hour_row = _row("Temperature", "TIME", period_end=None)
    hour_row["HistoryResolution"] = None
    inferred_hour_payload = rows_to_payload(
        [hour_row],
        resolution_lookup={(8, "temperature"): "hour"},
    )[0]
    assert inferred_hour_payload["PeriodEnd"] == "2026-12-07 10:00:00"

    trigger_payload = rows_to_payload([_row("MotorTrigger", "TRIGGER")])[0]
    assert trigger_payload["StorageType"] == "TRIGGER"

    # The server uses this exact marker to run report/trigger enrichment
    # immediately after ingesting the ordered trigger snapshot.
    synthetic_trigger_payload = rows_to_payload(
        [_row("__TRIGGER_REGISTER_100", "TRIGGER")]
    )[0]
    assert synthetic_trigger_payload["StorageType"] == "TRIGGER_SIGNAL"

    # Unknown legacy records are preserved in the queue and are not assigned
    # a guessed storage type.
    unknown_payload = rows_to_payload([_row("UnmappedLegacyTag")])[0]
    assert "StorageType" not in unknown_payload

    print("STORE & FORWARD PAYLOAD TESTS OK")


if __name__ == "__main__":
    main()
