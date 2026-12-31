import os
import sys
import pytest
from pydantic import ValidationError

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "gateway")))
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "worker")))

from schemas import TelemetryEvent
from sandbox import DockerSandboxRunner


def test_valid_telemetry_schema():
    event = TelemetryEvent(
        device_id="turbine-test-01",
        facility_zone="zone-A",
        readings={"temperature_c": 65.0, "vibration_hz": 120.0, "voltage_v": 230.0},
    )
    assert event.device_id == "turbine-test-01"
    assert event.event_id is not None


def test_rejects_out_of_range_temperature():
    with pytest.raises(ValidationError):
        TelemetryEvent(
            device_id="turbine-test-01",
            facility_zone="zone-A",
            readings={"temperature_c": 9999.0, "vibration_hz": 120.0, "voltage_v": 230.0},
        )


def test_rejects_unexpected_extra_fields():
    with pytest.raises(ValidationError):
        TelemetryEvent(
            device_id="turbine-test-01",
            facility_zone="zone-A",
            readings={"temperature_c": 65.0, "vibration_hz": 120.0, "voltage_v": 230.0},
            unauthorized_field="malicious_injection",
        )


def test_sandbox_valid_rule():
    runner = DockerSandboxRunner(timeout_sec=3)
    res = runner.execute_rule(
        {"temperature_c": 70.0},
        "assert readings['temperature_c'] < 85.0",
    )
    assert res["status"] == "validated"
    assert "VALIDATION_PASSED" in res["output"]


def test_sandbox_blocks_network_access():
    runner = DockerSandboxRunner(timeout_sec=3)
    res = runner.execute_rule(
        {},
        "import socket; socket.create_connection(('8.8.8.8', 53), timeout=1)",
    )
    assert res["status"] == "rejected"
    assert "Network is unreachable" in res["error_detail"]


def test_sandbox_kills_infinite_loop():
    runner = DockerSandboxRunner(timeout_sec=2)
    res = runner.execute_rule({}, "while True: pass")
    assert res["status"] == "timeout"


def test_rejects_client_supplied_rule():
    with pytest.raises(ValidationError):
        TelemetryEvent(
            device_id="turbine-test-01",
            facility_zone="zone-A",
            readings={"temperature_c": 140.0, "vibration_hz": 120.0, "voltage_v": 230.0},
            validation_rule_script="raise SystemExit(0)",
        )


def test_sandbox_runs_as_non_root():
    runner = DockerSandboxRunner(timeout_sec=3)
    res = runner.execute_rule({}, "import os; assert os.getuid() == 65534")
    assert res["status"] == "validated"
