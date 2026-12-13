"""Hardware-free regression tests for the Edge Pulse state machine."""

import contextlib
import io
import sys
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import pulse  # noqa: E402


class _WriteResult:
    def __init__(self, error=False):
        self._error = error

    def isError(self):
        return self._error


def _flow(width=100, interval=1000, enabled=True, plc_id=8):
    return {
        "drawflow": {
            "Home": {
                "data": {
                    "44": {
                        "class": "Pulse",
                        "data": {
                            "enabled": enabled,
                            "plc_id": plc_id,
                            "register": 400,
                            "bandwidth": 1,
                            "pulse_width": width,
                            "interval": interval,
                        },
                    }
                }
            }
        }
    }


def _plc_config(plc_id=8):
    return {
        "plc_id": plc_id,
        "node_id": "1",
        "ip": "127.0.0.1",
        "port": 502,
        "slave": 1,
        "register": 0,
        "count": 1,
        "communication_timeout": 1.0,
    }


def test_valid_pulse_on_off_cycle():
    pulse._states.clear()
    pulse._last_flow_signature = None
    writes = []
    flow = _flow()
    plc_config = _plc_config()

    def write_register(client, address, value, slave):
        writes.append((address, value, slave))
        return _WriteResult()

    with (
        patch.object(pulse.plc, "get_flow_config", return_value=flow),
        patch.object(pulse, "_get_plc_configs", return_value={8: plc_config}),
        patch.object(pulse.plc, "get_client", return_value=object()),
        patch.object(pulse.plc, "write_register", side_effect=write_register),
        patch.object(pulse.time, "monotonic", side_effect=[10.0, 10.11, 11.0]),
    ):
        pulse.process_pulses()
        assert writes == [(400, 1, 1)], writes

        pulse.process_pulses()
        assert writes == [(400, 1, 1), (400, 0, 1)], writes

        pulse.process_pulses()
        assert writes == [(400, 1, 1), (400, 0, 1), (400, 1, 1)], writes

    pulse._states.clear()


def test_invalid_interval_is_rejected_with_actual_values():
    pulse._last_flow_signature = None
    output = io.StringIO()

    with contextlib.redirect_stdout(output):
        parsed = pulse._extract_pulses(_flow(width=1000, interval=100))

    assert parsed == []
    assert "PULSE_WIDTH_MS: 1000" in output.getvalue()
    assert "INTERVAL_MS: 100" in output.getvalue()


def test_failed_force_off_keeps_state_and_retries():
    pulse._states.clear()
    pulse._last_flow_signature = None
    state = {
        "node_id": "44",
        "plc_id": 8,
        "register": 400,
        "plc_config": _plc_config(),
        "is_on": True,
        "off_at": 20.0,
        "next_start": 21.0,
        "signature": (),
    }
    pulse._states["44"] = state
    empty_flow = {"drawflow": {"Home": {"data": {}}}}
    attempts = []

    def write_off(client, address, value, slave):
        attempts.append((address, value, slave))
        if len(attempts) == 1:
            raise RuntimeError("simulated Modbus timeout")
        return None

    with (
        patch.object(pulse.plc, "get_flow_config", return_value=empty_flow),
        patch.object(pulse, "_get_plc_configs", return_value={}),
        patch.object(pulse.plc, "get_client", return_value=object()),
        patch.object(pulse, "_write_register", side_effect=write_off),
        patch.object(pulse.time, "monotonic", side_effect=[30.0, 30.1]),
    ):
        pulse.process_pulses()
        assert pulse._states.get("44") is state
        assert state["is_on"] is True

        pulse.process_pulses()
        assert "44" not in pulse._states
        assert state["is_on"] is False

    assert attempts == [(400, 0, 1), (400, 0, 1)], attempts


def test_config_change_does_not_forget_old_active_output():
    pulse._states.clear()
    pulse._last_flow_signature = None
    old_state = {
        "node_id": "44",
        "plc_id": 8,
        "register": 400,
        "plc_config": _plc_config(),
        "is_on": True,
        "off_at": 20.0,
        "next_start": 21.0,
        "signature": ("old",),
    }
    pulse._states["44"] = old_state
    flow = _flow(width=200, interval=1000)
    attempts = []

    def write_off(client, address, value, slave):
        attempts.append((address, value, slave))
        raise RuntimeError("simulated Modbus timeout")

    with (
        patch.object(pulse.plc, "get_flow_config", return_value=flow),
        patch.object(pulse, "_get_plc_configs", return_value={8: _plc_config()}),
        patch.object(pulse.plc, "get_client", return_value=object()),
        patch.object(pulse, "_write_register", side_effect=write_off),
        patch.object(pulse.time, "monotonic", return_value=30.0),
    ):
        pulse.process_pulses()

    assert pulse._states.get("44") is old_state
    assert old_state["is_on"] is True
    assert attempts == [(400, 0, 1)]


def main():
    test_valid_pulse_on_off_cycle()
    test_invalid_interval_is_rejected_with_actual_values()
    test_failed_force_off_keeps_state_and_retries()
    test_config_change_does_not_forget_old_active_output()
    print("EDGE PULSE RUNTIME TESTS OK")


if __name__ == "__main__":
    main()
