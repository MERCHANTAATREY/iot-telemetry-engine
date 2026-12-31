import asyncio
import json
import logging
import os
import signal

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.errors import CommitFailedError, IllegalStateError
from db_sink import PostgresTelemetrySink
from processor import Processor, process_batch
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

    processor = Processor(
        sandbox,
        producer,
        db_sink,
        VALIDATED_TOPIC,
        DLQ_TOPIC,
        poison_errors=(asyncpg.exceptions.DataError,),
    )

    try:
        while not stop_event.is_set():
            records = await consumer.getmany(timeout_ms=1000, max_records=10)
            await process_batch(
                records,
                consumer,
                processor,
                stop_event,
                commit_errors=(CommitFailedError, IllegalStateError),
            )
    finally:
        logger.info("Shutting down worker resources gracefully...")
        await consumer.stop()
        await producer.stop()
        await db_sink.close()


if __name__ == "__main__":
    asyncio.run(run_worker())
