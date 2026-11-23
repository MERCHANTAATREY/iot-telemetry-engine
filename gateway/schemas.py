from datetime import datetime, timezone
from typing import Any, Dict
from uuid import UUID, uuid4
from pydantic import BaseModel, ConfigDict, Field, field_validator


class SensorReadings(BaseModel):
    model_config = ConfigDict(extra="allow")

    temperature_c: float = Field(
        ...,
        ge=-100.0,
        le=500.0,
        description="Ambient or motor temperature in Celsius.",
    )
    vibration_hz: float = Field(
        ...,
        ge=0.0,
        le=10000.0,
        description="Mechanical vibration frequency in Hz.",
    )
    voltage_v: float = Field(
        ...,
        ge=0.0,
        le=1000.0,
        description="Operating input voltage in Volts.",
    )


class TelemetryEvent(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    event_id: UUID = Field(
        default_factory=uuid4,
        description="Unique trace ID for end-to-end distributed observability.",
    )
    device_id: str = Field(
        ...,
        min_length=3,
        max_length=64,
        pattern=r"^[a-zA-Z0-9_-]+$",
        description="Unique edge sensor identifier.",
    )
    facility_zone: str = Field(
        ...,
        min_length=2,
        max_length=50,
        description="Industrial plant zone or sector.",
    )
    timestamp: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="UTC ISO-8601 ingestion timestamp.",
    )
    readings: SensorReadings
    validation_rule_script: str = Field(
        default="assert readings['temperature_c'] < 85.0, 'Thermal threshold exceeded'",
        min_length=1,
        max_length=5000,
        description="Custom Python rule executed inside an isolated sandbox container.",
    )
    metadata: Dict[str, Any] = Field(
        default_factory=dict,
        description="Optional edge firmware or gateway metadata.",
    )

    @field_validator("validation_rule_script")
    @classmethod
    def prevent_blank_script(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("validation_rule_script cannot be blank.")
        return value


class IngestionReceipt(BaseModel):
    status: str = "queued"
    event_id: UUID
    device_id: str
    topic: str
    partition: int
    offset: int
