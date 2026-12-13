import time

import plc


_states = {}
_last_flow_signature = None


def _write_register(client, address, value, slave):
    result = plc.write_register(
        client,
        address,
        value,
        slave,
    )

    if result is None or result.isError():
        raise RuntimeError("PLC rejected the Modbus write")


def _parse_positive_number(value, name, node_id):
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        raise ValueError(f"Invalid {name} in Pulse node {node_id}")
    if parsed <= 0:
        raise ValueError(f"{name} must be greater than zero in Pulse node {node_id}")
    return parsed


def _enabled(value):
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() not in {"0", "false", "no", "off", ""}


def _extract_pulses(flow):
    try:
        nodes = flow["drawflow"]["Home"]["data"]
    except Exception as exc:
        print("PULSE FLOW FORMAT ERROR:", exc)
        return []
    if not isinstance(nodes, dict):
        print("PULSE FLOW FORMAT ERROR: Home.data is not an object")
        return []

    pulses = []
    pulse_node_ids = []
    for node_id, node in nodes.items():
        if not isinstance(node, dict):
            continue
        node_name = node.get("class") or node.get("name")
        if str(node_name).strip() != "Pulse":
            continue
        pulse_node_ids.append(str(node_id))
        data = node.get("data", {})
        if not isinstance(data, dict):
            data = {}
        config = data.get("config")
        if isinstance(config, dict):
            merged = dict(config)
            merged.update({key: value for key, value in data.items() if key != "config"})
            data = merged

        try:
            plc_id = int(data.get("plc_id"))
            register = int(data.get("register"))
            bandwidth = int(data.get("bandwidth", 1))
            pulse_width_ms = _parse_positive_number(data.get("pulse_width"), "pulse_width", node_id)
            interval_ms = _parse_positive_number(data.get("interval"), "interval", node_id)
        except (TypeError, ValueError) as exc:
            print("PULSE CONFIG ERROR:", "NODE:", node_id, exc)
            continue

        if plc_id <= 0:
            print("PULSE CONFIG ERROR: invalid PLC_ID", node_id, plc_id)
            continue
        if register < 0 or register > 65535:
            print("PULSE CONFIG ERROR: invalid register", node_id, register)
            continue
        if bandwidth < 0 or bandwidth > 65535:
            print("PULSE CONFIG ERROR: pulse ON value must be between 0 and 65535", node_id)
            continue
        if interval_ms <= pulse_width_ms:
            print("PULSE CONFIG ERROR: Interval must be greater than Pulse Width", "NODE:", node_id, "PULSE_WIDTH_MS:", pulse_width_ms, "INTERVAL_MS:", interval_ms)
            continue

        pulses.append({
            "node_id": str(node_id),
            "plc_id": plc_id,
            "register": register,
            "bandwidth": bandwidth,
            "pulse_width": pulse_width_ms / 1000.0,
            "interval": interval_ms / 1000.0,
            "enabled": _enabled(data.get("enabled", True)),
        })

    global _last_flow_signature
    signature = tuple(
        (
            pulse["node_id"],
            pulse["plc_id"],
            pulse["register"],
            pulse["bandwidth"],
            pulse["pulse_width"],
            pulse["interval"],
            pulse["enabled"],
        )
        for pulse in pulses
    )
    if signature != _last_flow_signature:
        _last_flow_signature = signature
        print("PULSE NODES FOUND:", list(pulse_node_ids), "VALID:", [p["node_id"] for p in pulses])
    return pulses


def _get_plc_configs(flow):
    try:
        nodes = flow["drawflow"]["Home"]["data"]
        return plc._extract_plc_configs(nodes)
    except Exception as exc:
        print("PULSE PLC CONFIG ERROR:", exc)
        return {}


def _state_signature(pulse):
    return (
        pulse["plc_id"], pulse["register"], pulse["bandwidth"],
        pulse["pulse_width"], pulse["interval"], pulse["enabled"],
    )


def _force_off(state, plc_configs):
    """Turn an active output off; keep its state when the write cannot be confirmed."""
    if not state.get("is_on"):
        return True

    # Keep the last known PLC connection details with the state. If the Flow
    # node or PLCReader is removed/edited while the output is ON, Edge must
    # still be able to attempt the OFF write using the original target.
    plc_config = state.get("plc_config") or plc_configs.get(int(state["plc_id"]))
    if plc_config is None:
        print("PULSE FORCE OFF ERROR:", "NODE:", state["node_id"], "PLC configuration unavailable")
        return False

    client = plc.get_client(plc_config)
    if client is None:
        print("PULSE FORCE OFF ERROR:", "NODE:", state["node_id"], "PLC connection unavailable")
        return False

    try:
        _write_register(client, state["register"], 0, plc_config["slave"])
        state["is_on"] = False
        print("PULSE FORCED OFF:", "NODE:", state["node_id"], "PLC_ID:", state["plc_id"], "REGISTER:", state["register"])
        return True
    except Exception as exc:
        print("PULSE FORCE OFF ERROR:", "NODE:", state["node_id"], exc)
        return False


def process_pulses():
    """Execute every enabled Pulse node in the company Flow on Edge."""
    flow = plc.get_flow_config()
    if not flow:
        return

    pulses = _extract_pulses(flow)
    plc_configs = _get_plc_configs(flow)
    now = time.monotonic()
    active_ids = {pulse["node_id"] for pulse in pulses}

    for node_id in list(_states):
        if node_id in active_ids:
            continue
        state = _states[node_id]
        if _force_off(state, plc_configs):
            _states.pop(node_id, None)

    for pulse in pulses:
        node_id = pulse["node_id"]
        plc_config = plc_configs.get(pulse["plc_id"])
        state = _states.get(node_id)
        if not pulse["enabled"]:
            if state is not None and _force_off(state, plc_configs):
                _states.pop(node_id, None)
            continue

        if plc_config is None:
            print("PULSE PLC NOT FOUND:", "NODE:", node_id, "PLC_ID:", pulse["plc_id"])
            if state is not None and _force_off(state, plc_configs):
                _states.pop(node_id, None)
            continue

        signature = _state_signature(pulse)
        if state is None or state.get("signature") != signature:
            if state is not None and not _force_off(state, plc_configs):
                # Do not discard the old target while it may still be ON.
                # Retry the OFF write on the next scheduler pass.
                continue
            state = {
                "node_id": node_id,
                "plc_id": pulse["plc_id"],
                "register": pulse["register"],
                "plc_config": dict(plc_config),
                "is_on": False,
                "off_at": 0.0,
                "next_start": now,
                "signature": signature,
            }
            _states[node_id] = state
            print("PULSE CONFIG LOADED:", "NODE:", node_id, "PLC_ID:", pulse["plc_id"], "REGISTER:", pulse["register"], "ON_VALUE:", pulse["bandwidth"], "PULSE_WIDTH_MS:", int(pulse["pulse_width"] * 1000), "INTERVAL_MS:", int(pulse["interval"] * 1000))

        if state["is_on"] and now >= state["off_at"]:
            client = plc.get_client(plc_config)
            if client is not None:
                try:
                    _write_register(client, pulse["register"], 0, plc_config["slave"])
                    state["is_on"] = False
                    print("PULSE OFF:", "NODE:", node_id, "PLC_ID:", pulse["plc_id"], "REGISTER:", pulse["register"])
                except Exception as exc:
                    print("PULSE OFF ERROR:", "NODE:", node_id, exc)
                    continue

        if not state["is_on"] and now >= state["next_start"]:
            client = plc.get_client(plc_config)
            if client is None:
                continue
            try:
                _write_register(client, pulse["register"], pulse["bandwidth"], plc_config["slave"])
                state["is_on"] = True
                state["off_at"] = now + pulse["pulse_width"]
                state["next_start"] = now + pulse["interval"]
                print("PULSE ON:", "NODE:", node_id, "PLC_ID:", pulse["plc_id"], "REGISTER:", pulse["register"], "VALUE:", pulse["bandwidth"])
            except Exception as exc:
                print("PULSE ON ERROR:", "NODE:", node_id, exc)
