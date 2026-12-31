"""Validation rules owned by the server. Clients cannot send or change them."""

THERMAL = "assert readings['temperature_c'] < 85.0, 'Thermal threshold exceeded'"
POWER = THERMAL + "\nassert 210 <= readings['voltage_v'] <= 250, 'Voltage out of range'"

RULE_BY_DEVICE = {"pump-cooling-01": THERMAL}


def rule_for(device_id: str) -> str:
    """Return the rule for a device. Unknown devices get the stricter rule."""
    return RULE_BY_DEVICE.get(device_id, POWER)
