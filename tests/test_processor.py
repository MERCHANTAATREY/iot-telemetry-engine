import asyncio
import json
import os
import sys
from collections import namedtuple

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "worker")))

from processor import Processor, process_batch
from rules import rule_for

Msg = namedtuple("Msg", "offset value")


class Sandbox:
    def execute_rule(self, readings, rule):
        try:
            exec(rule, {"readings": readings})  # fixed server rules only
        except AssertionError:
            return {"status": "rejected"}
        return {"status": "validated"}


class Producer:
    def __init__(self):
        self.sent = []

    async def send_and_wait(self, topic, key, value):
        self.sent.append((topic, value))


class Sink:
    def __init__(self, failures=0, error=ConnectionError):
        self.failures, self.error, self.rows = failures, error, []

    async def persist_event(self, event):
        if self.failures:
            self.failures -= 1
            raise self.error("db down")
        self.rows.append(event)


class Consumer:
    def __init__(self):
        self.commits = []

    async def commit(self, offsets):
        self.commits.append(offsets)


def raw(temp=65.0, **extra):
    return json.dumps({
        "event_id": "12345678-1234-5678-1234-567812345678",
        "device_id": "turbine-north-01", "facility_zone": "zone-A",
        "timestamp": "2026-01-01T00:00:00+00:00",
        "readings": {"temperature_c": temp, "vibration_hz": 100, "voltage_v": 230},
        **extra,
    }).encode()


def run(messages, sink, stop=False, **options):
    producer, consumer = Producer(), Consumer()
    processor = Processor(Sandbox(), producer, sink, "ok", "dlq", retry_delay=0, **options)

    async def go():
        event = asyncio.Event()
        if stop:
            event.set()
        await process_batch({"tp": messages}, consumer, processor, event)

    asyncio.run(go())
    return producer, consumer


def test_commits_each_offset_after_processing():
    _, consumer = run([Msg(5, raw()), Msg(6, raw())], Sink())
    assert consumer.commits == [{"tp": 6}, {"tp": 7}]


def test_database_error_is_retried_before_commit():
    sink = Sink(failures=2)
    producer, consumer = run([Msg(0, raw())], sink)
    assert len(sink.rows) == 1 and len(producer.sent) == 1 and consumer.commits == [{"tp": 1}]


def test_malformed_message_goes_to_dlq_and_is_committed():
    producer, consumer = run([Msg(0, b"not json"), Msg(1, raw())], Sink())
    assert [t for t, _ in producer.sent] == ["dlq", "ok"]
    assert len(consumer.commits) == 2


def test_database_rejection_goes_to_dlq():
    producer, _ = run([Msg(0, raw())], Sink(failures=1, error=ValueError),
                      poison_errors=(ValueError,))
    assert [t for t, _ in producer.sent] == ["dlq"]


def test_stop_does_not_commit():
    _, consumer = run([Msg(0, raw())], Sink(), stop=True)
    assert consumer.commits == []


def test_sender_cannot_approve_its_own_reading():
    producer, _ = run([Msg(0, raw(140, validation_rule_script="raise SystemExit(0)"))], Sink())
    assert [t for t, _ in producer.sent] == ["dlq"]


def test_pump_uses_thermal_rule_only():
    assert "voltage" not in rule_for("pump-cooling-01")
    assert "voltage" in rule_for("unknown-device")
