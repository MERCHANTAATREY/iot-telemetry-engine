CREATE TABLE IF NOT EXISTS validated_telemetry (
    event_id UUID PRIMARY KEY,
    device_id VARCHAR(64) NOT NULL,
    facility_zone VARCHAR(50) NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL,
    temperature_c DOUBLE PRECISION NOT NULL,
    vibration_hz DOUBLE PRECISION NOT NULL,
    voltage_v DOUBLE PRECISION NOT NULL,
    execution_ms DOUBLE PRECISION NOT NULL,
    metadata JSONB DEFAULT '{}'::jsonb
);

CREATE INDEX IF NOT EXISTS idx_validated_device_time
    ON validated_telemetry (device_id, recorded_at DESC);

CREATE TABLE IF NOT EXISTS telemetry_anomalies (
    event_id UUID PRIMARY KEY,
    device_id VARCHAR(64) NOT NULL,
    facility_zone VARCHAR(50) NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL,
    status VARCHAR(32) NOT NULL,
    reason TEXT NOT NULL,
    error_detail TEXT,
    raw_readings JSONB NOT NULL,
    execution_ms DOUBLE PRECISION NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_anomalies_device_time
    ON telemetry_anomalies (device_id, recorded_at DESC);
