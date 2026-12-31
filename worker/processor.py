"""Message handling, kept free of third-party imports so it can be tested with fakes."""
import asyncio
import json
import logging
from datetime import datetime, timezone
from uuid import UUID

from rules import rule_for

logger = logging.getLogger("telemetry-processor")


class BadEvent(ValueError):
    """The message can never be processed, so retrying is pointless."""


class SandboxUnavailable(RuntimeError):
    """The sandbox itself failed; the reading has not been judged."""


def parse_event(raw: bytes) -> dict:
    try:
        event = json.loads(raw.decode("utf-8"))
        UUID(event["event_id"])
        for key, limit in (("device_id", 64), ("facility_zone", 50)):
            if not isinstance(event[key], str) or not 0 < len(event[key]) <= limit:
                raise BadEvent(f"invalid {key}")
        datetime.fromisoformat(event["timestamp"])
        for key in ("temperature_c", "vibration_hz", "voltage_v"):
            float(event["readings"][key])
        if not isinstance(event.get("metadata", {}), dict):
            raise BadEvent("metadata must be an object")
    except BadEvent:
        raise
    except (KeyError, TypeError, ValueError, AttributeError) as exc:
        raise BadEvent(f"malformed event: {exc!r}") from exc
    return event


class Processor:
    def __init__(self, sandbox, producer, sink, validated_topic, dlq_topic,
                 poison_errors=(), retry_delay=1.0, max_delay=30.0):
        self.sandbox = sandbox
        self.producer = producer
        self.sink = sink
        self.validated_topic = validated_topic
        self.dlq_topic = dlq_topic
        self.poison_errors = tuple(poison_errors)
        self.retry_delay = retry_delay
        self.max_delay = max_delay

    async def _dead_letter(self, raw: bytes, error: Exception) -> None:
        logger.error("Sending unprocessable message to DLQ: %s", error)
        await self.producer.send_and_wait(
            topic=self.dlq_topic,
            key=None,
            value={"raw": raw.decode("utf-8", errors="replace"), "error": str(error)},
        )

    async def handle(self, raw: bytes) -> None:
        try:
            event = parse_event(raw)
        except BadEvent as exc:
            await self._dead_letter(raw, exc)
            return

        result = await asyncio.to_thread(
            self.sandbox.execute_rule, event["readings"], rule_for(event["device_id"])
        )
        if result["status"] == "sandbox_error":
            raise SandboxUnavailable(result.get("error_detail", "sandbox failure"))

        enriched = {
            **event,
            "processed_at": datetime.now(timezone.utc).isoformat(),
            "sandbox_result": result,
        }
        target = self.validated_topic if result["status"] == "validated" else self.dlq_topic

        # Database first: if it rejects the event, nothing has been published as valid.
        try:
            await self.sink.persist_event(enriched)
        except self.poison_errors as exc:
            await self._dead_letter(raw, exc)
            return

        await self.producer.send_and_wait(topic=target, key=event["device_id"], value=enriched)
        logger.info("Processed event_id=%s -> %s", event["event_id"], target)


async def process_batch(records, consumer, processor, stop_event, commit_errors=()) -> None:
    """Process messages in order, committing each offset only after it succeeds."""
    commit_errors = tuple(commit_errors)
    for tp, messages in records.items():
        for msg in messages:
            delay = processor.retry_delay
            while True:
                # Returning (not skipping) means no later offset can be committed.
                if stop_event.is_set():
                    return
                try:
                    await processor.handle(msg.value)
                    break
                except Exception:
                    logger.exception("Processing failed, retrying in %ss", delay)
                    await asyncio.sleep(delay)
                    delay = min(delay * 2, processor.max_delay)
            try:
                await consumer.commit({tp: msg.offset + 1})
            except commit_errors as exc:
                # The partition moved to another worker; it will redeliver from the last commit.
                logger.warning("Commit failed for %s: %s", tp, exc)
                break
