import json
import logging
from datetime import datetime
from typing import Any, Dict, Optional

import asyncpg

logger = logging.getLogger("telemetry-db-sink")


class PostgresTelemetrySink:
    def __init__(self, dsn: str):
        self.dsn = dsn
        self.pool: Optional[asyncpg.Pool] = None

    async def connect(self) -> None:
        logger.info("Initializing PostgreSQL connection pool...")
        self.pool = await asyncpg.create_pool(dsn=self.dsn, min_size=2, max_size=10)
        logger.info("PostgreSQL connection pool ready.")

    async def close(self) -> None:
        if self.pool:
            await self.pool.close()
            logger.info("PostgreSQL connection pool closed.")

    async def persist_event(self, enriched_event: Dict[str, Any]) -> None:
        if not self.pool:
            raise RuntimeError("Database connection pool is not initialized.")

        sandbox_result = enriched_event.get("sandbox_result", {})
        status = sandbox_result.get("status", "unknown")
        readings = enriched_event.get("readings", {})

        recorded_at = datetime.fromisoformat(enriched_event["timestamp"])
        processed_at = datetime.fromisoformat(enriched_event["processed_at"])

        async with self.pool.acquire() as conn:
            if status == "validated":
                await conn.execute(
                    """
                    INSERT INTO validated_telemetry (
                        event_id, device_id, facility_zone, recorded_at, processed_at,
                        temperature_c, vibration_hz, voltage_v, execution_ms, metadata
                    )
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10::jsonb)
                    ON CONFLICT (event_id) DO NOTHING
                    """,
                    enriched_event["event_id"],
                    enriched_event["device_id"],
                    enriched_event["facility_zone"],
                    recorded_at,
                    processed_at,
                    float(readings.get("temperature_c", 0.0)),
                    float(readings.get("vibration_hz", 0.0)),
                    float(readings.get("voltage_v", 0.0)),
                    float(sandbox_result.get("execution_ms", 0.0)),
                    json.dumps(enriched_event.get("metadata", {})),
                )
            else:
                await conn.execute(
                    """
                    INSERT INTO telemetry_anomalies (
                        event_id, device_id, facility_zone, recorded_at, processed_at,
                        status, reason, error_detail, raw_readings, execution_ms
                    )
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::jsonb, $10)
                    ON CONFLICT (event_id) DO NOTHING
                    """,
                    enriched_event["event_id"],
                    enriched_event["device_id"],
                    enriched_event["facility_zone"],
                    recorded_at,
                    processed_at,
                    status,
                    sandbox_result.get("reason", "Unknown failure"),
                    sandbox_result.get("error_detail", ""),
                    json.dumps(readings),
                    float(sandbox_result.get("execution_ms", 0.0)),
                )
