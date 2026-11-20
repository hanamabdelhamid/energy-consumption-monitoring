-- Initial PostgreSQL schema for energy-monitoring results.
-- PostgreSQL executes this file automatically when the data volume is first created.

CREATE TABLE IF NOT EXISTS energy_readings (
    reading_id       VARCHAR(80) PRIMARY KEY,
    schema_version   VARCHAR(10) NOT NULL,
    measured_at      TIMESTAMPTZ NOT NULL,
    device_id        VARCHAR(80) NOT NULL,
    device_type      VARCHAR(80) NOT NULL,
    location         VARCHAR(160) NOT NULL,
    flow_type        VARCHAR(20) NOT NULL CHECK (flow_type IN ('consumption', 'generation')),
    power_w          DOUBLE PRECISION NOT NULL CHECK (power_w >= 0),
    voltage_v        DOUBLE PRECISION NOT NULL CHECK (voltage_v >= 0),
    current_a        DOUBLE PRECISION CHECK (current_a IS NULL OR current_a >= 0),
    interval_seconds INTEGER NOT NULL CHECK (interval_seconds > 0),
    energy_kwh       DOUBLE PRECISION NOT NULL CHECK (energy_kwh >= 0),
    inserted_at      TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_energy_readings_measured_at
    ON energy_readings (measured_at);
CREATE INDEX IF NOT EXISTS idx_energy_readings_device_time
    ON energy_readings (device_id, measured_at);
CREATE INDEX IF NOT EXISTS idx_energy_readings_flow_time
    ON energy_readings (flow_type, measured_at);

CREATE TABLE IF NOT EXISTS energy_analytics (
    window_start       TIMESTAMPTZ NOT NULL,
    window_end         TIMESTAMPTZ NOT NULL,
    device_id          VARCHAR(80) NOT NULL,
    device_type        VARCHAR(80) NOT NULL,
    location           VARCHAR(160) NOT NULL,
    flow_type          VARCHAR(20) NOT NULL CHECK (flow_type IN ('consumption', 'generation')),
    total_energy_kwh   DOUBLE PRECISION NOT NULL CHECK (total_energy_kwh >= 0),
    average_power_w    DOUBLE PRECISION NOT NULL CHECK (average_power_w >= 0),
    maximum_power_w    DOUBLE PRECISION NOT NULL CHECK (maximum_power_w >= 0),
    reading_count      INTEGER NOT NULL CHECK (reading_count >= 0),
    computed_at        TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (window_start, window_end, device_id, flow_type),
    CHECK (window_end > window_start)
);

CREATE TABLE IF NOT EXISTS energy_alerts (
    alert_id           VARCHAR(80) PRIMARY KEY,
    reading_id         VARCHAR(80),
    detected_at        TIMESTAMPTZ NOT NULL,
    device_id          VARCHAR(80) NOT NULL,
    device_type        VARCHAR(80) NOT NULL,
    alert_type         VARCHAR(80) NOT NULL,
    severity           VARCHAR(20) NOT NULL CHECK (severity IN ('low', 'medium', 'high', 'critical')),
    message            TEXT NOT NULL,
    observed_power_w   DOUBLE PRECISION CHECK (observed_power_w IS NULL OR observed_power_w >= 0),
    baseline_power_w   DOUBLE PRECISION CHECK (baseline_power_w IS NULL OR baseline_power_w >= 0),
    created_at         TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_energy_alerts_detected_at
    ON energy_alerts (detected_at);
