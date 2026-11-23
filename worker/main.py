import asyncio
import json
import logging
import os
import signal
from datetime import datetime, timezone

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from db_sink import PostgresTelemetrySink
from sandbox import DockerSandboxRunner

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("telemetry-worker")

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
RAW_TOPIC = os.getenv("KAFKA_RAW_TOPIC", "telemetry-raw")
VALIDATED_TOPIC = os.getenv("KAFKA_VALIDATED_TOPIC", "telemetry-validated")
DLQ_TOPIC = os.getenv("KAFKA_DLQ_TOPIC", "telemetry-dlq")
CONSUMER_GROUP = os.getenv("KAFKA_CONSUMER_GROUP", "telemetry-sandbox-workers")
SANDBOX_TIMEOUT_SEC = int(os.getenv("SANDBOX_TIMEOUT_SEC", "5"))
DATABASE_URL = os.getenv(
    "DATABASE_URL", "postgresql://telemetry_user:telemetry_pass@localhost:5432/telemetry_db"
)


async def run_worker() -> None:
    sandbox = DockerSandboxRunner(timeout_sec=SANDBOX_TIMEOUT_SEC)
    await asyncio.to_thread(sandbox.ensure_image)

    db_sink = PostgresTelemetrySink(dsn=DATABASE_URL)
    await db_sink.connect()

    consumer = AIOKafkaConsumer(
        RAW_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=CONSUMER_GROUP,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )
    producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        acks="all",
        enable_idempotence=True,
    )

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop_event.set)

    await consumer.start()
    await producer.start()
    logger.info(
        "Worker active | listening='%s' -> [valid='%s', dlq='%s'] + PostgreSQL sink",
        RAW_TOPIC,
        VALIDATED_TOPIC,
        DLQ_TOPIC,
    )

    try:
        while not stop_event.is_set():
            records = await consumer.getmany(timeout_ms=1000, max_records=10)
            for _tp, messages in records.items():
                for msg in messages:
                    event = msg.value
                    event_id = event.get("event_id", "unknown")
                    device_id = event.get("device_id", "unknown")
                    readings = event.get("readings", {})
                    rule_script = event.get("validation_rule_script", "")

                    logger.info("Sandboxing event_id=%s | device=%s", event_id, device_id)

                    sandbox_result = await asyncio.to_thread(
                        sandbox.execute_rule, readings, rule_script
                    )

                    enriched_event = {
                        **event,
                        "processed_at": datetime.now(timezone.utc).isoformat(),
                        "sandbox_result": sandbox_result,
                    }

                    target_topic = (
                        VALIDATED_TOPIC
                        if sandbox_result.get("status") == "validated"
                        else DLQ_TOPIC
                    )

                    await producer.send_and_wait(
                        topic=target_topic,
                        key=device_id,
                        value=enriched_event,
                    )
                    await db_sink.persist_event(enriched_event)
                    await consumer.commit()

                    logger.info(
                        "Persisted & routed event_id=%s -> %s (status=%s, time=%sms)",
                        event_id,
                        target_topic,
                        sandbox_result.get("status"),
                        sandbox_result.get("execution_ms"),
                    )
    finally:
        logger.info("Shutting down worker resources gracefully...")
        await consumer.stop()
        await producer.stop()
        await db_sink.close()


if __name__ == "__main__":
    asyncio.run(run_worker())
