import json
import logging
import os
from contextlib import asynccontextmanager
from typing import Optional

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError
from fastapi import FastAPI, HTTPException, status

from schemas import IngestionReceipt, TelemetryEvent

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("telemetry-gateway")

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_RAW_TOPIC = os.getenv("KAFKA_RAW_TOPIC", "telemetry-raw")

producer: Optional[AIOKafkaProducer] = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global producer
    logger.info("Connecting AIOKafkaProducer to %s...", KAFKA_BOOTSTRAP_SERVERS)
    producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        acks="all",
        enable_idempotence=True,
    )
    await producer.start()
    logger.info("Kafka producer connected and ready.")
    yield
    logger.info("Shutting down Kafka producer...")
    await producer.stop()


app = FastAPI(
    title="Real-Time IoT & Edge Telemetry Engine",
    description="High-throughput asynchronous sensor ingestion gateway backed by Apache Kafka.",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/health", tags=["Observability"])
async def health_check():
    if producer is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Kafka producer is not initialized.",
        )
    return {
        "status": "healthy",
        "broker": KAFKA_BOOTSTRAP_SERVERS,
        "topic": KAFKA_RAW_TOPIC,
    }


@app.post(
    "/api/v1/telemetry",
    response_model=IngestionReceipt,
    status_code=status.HTTP_202_ACCEPTED,
    tags=["Ingestion"],
)
async def ingest_telemetry(event: TelemetryEvent):
    if producer is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Message broker connection unavailable.",
        )

    try:
        record = await producer.send_and_wait(
            topic=KAFKA_RAW_TOPIC,
            key=event.device_id,
            value=event.model_dump(mode="json"),
        )
        logger.info(
            "Queued event_id=%s | device=%s | topic=%s | partition=%d | offset=%d",
            event.event_id,
            event.device_id,
            record.topic,
            record.partition,
            record.offset,
        )
        return IngestionReceipt(
            event_id=event.event_id,
            device_id=event.device_id,
            topic=record.topic,
            partition=record.partition,
            offset=record.offset,
        )
    except KafkaError as exc:
        logger.error("Kafka publish failed for event_id=%s: %s", event.event_id, str(exc))
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail="Failed to persist telemetry event to streaming broker.",
        )
