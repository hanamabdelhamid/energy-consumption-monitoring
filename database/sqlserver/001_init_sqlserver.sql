-- SQL Server (T-SQL) version of database/init/001_init.sql.
-- Run once in SSMS (File > Open > this file > Execute). Safe to re-run.
-- All timestamps are stored in UTC.

IF DB_ID(N'energy_db') IS NULL
    CREATE DATABASE energy_db;
GO

USE energy_db;
GO

IF OBJECT_ID(N'dbo.energy_readings', N'U') IS NULL
CREATE TABLE dbo.energy_readings (
    reading_id       VARCHAR(80)   NOT NULL CONSTRAINT PK_energy_readings PRIMARY KEY,
    schema_version   VARCHAR(10)   NOT NULL,
    measured_at      DATETIME2(3)  NOT NULL,
    device_id        VARCHAR(80)   NOT NULL,
    device_type      VARCHAR(80)   NOT NULL,
    location         VARCHAR(160)  NOT NULL,
    flow_type        VARCHAR(20)   NOT NULL CONSTRAINT CK_energy_readings_flow
                         CHECK (flow_type IN ('consumption', 'generation')),
    power_w          FLOAT         NOT NULL CONSTRAINT CK_energy_readings_power   CHECK (power_w >= 0),
    voltage_v        FLOAT         NOT NULL CONSTRAINT CK_energy_readings_voltage CHECK (voltage_v >= 0),
    current_a        FLOAT         NULL     CONSTRAINT CK_energy_readings_current CHECK (current_a IS NULL OR current_a >= 0),
    interval_seconds INT           NOT NULL CONSTRAINT CK_energy_readings_interval CHECK (interval_seconds > 0),
    energy_kwh       FLOAT         NOT NULL CONSTRAINT CK_energy_readings_energy  CHECK (energy_kwh >= 0),
    inserted_at      DATETIME2(3)  NOT NULL CONSTRAINT DF_energy_readings_inserted DEFAULT SYSUTCDATETIME()
);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'idx_energy_readings_measured_at' AND object_id = OBJECT_ID(N'dbo.energy_readings'))
    CREATE INDEX idx_energy_readings_measured_at ON dbo.energy_readings (measured_at);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'idx_energy_readings_device_time' AND object_id = OBJECT_ID(N'dbo.energy_readings'))
    CREATE INDEX idx_energy_readings_device_time ON dbo.energy_readings (device_id, measured_at);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'idx_energy_readings_flow_time' AND object_id = OBJECT_ID(N'dbo.energy_readings'))
    CREATE INDEX idx_energy_readings_flow_time ON dbo.energy_readings (flow_type, measured_at);
GO

IF OBJECT_ID(N'dbo.energy_analytics', N'U') IS NULL
CREATE TABLE dbo.energy_analytics (
    window_start     DATETIME2(3)  NOT NULL,
    window_end       DATETIME2(3)  NOT NULL,
    device_id        VARCHAR(80)   NOT NULL,
    device_type      VARCHAR(80)   NOT NULL,
    location         VARCHAR(160)  NOT NULL,
    flow_type        VARCHAR(20)   NOT NULL CONSTRAINT CK_energy_analytics_flow
                         CHECK (flow_type IN ('consumption', 'generation')),
    total_energy_kwh FLOAT         NOT NULL CONSTRAINT CK_energy_analytics_total CHECK (total_energy_kwh >= 0),
    average_power_w  FLOAT         NOT NULL CONSTRAINT CK_energy_analytics_avg   CHECK (average_power_w >= 0),
    maximum_power_w  FLOAT         NOT NULL CONSTRAINT CK_energy_analytics_max   CHECK (maximum_power_w >= 0),
    reading_count    INT           NOT NULL CONSTRAINT CK_energy_analytics_count CHECK (reading_count >= 0),
    computed_at      DATETIME2(3)  NOT NULL CONSTRAINT DF_energy_analytics_computed DEFAULT SYSUTCDATETIME(),
    CONSTRAINT PK_energy_analytics PRIMARY KEY (window_start, window_end, device_id, flow_type),
    CONSTRAINT CK_energy_analytics_window CHECK (window_end > window_start)
);
GO

IF OBJECT_ID(N'dbo.energy_alerts', N'U') IS NULL
CREATE TABLE dbo.energy_alerts (
    alert_id         VARCHAR(80)    NOT NULL CONSTRAINT PK_energy_alerts PRIMARY KEY,
    reading_id       VARCHAR(80)    NULL,
    detected_at      DATETIME2(3)   NOT NULL,
    device_id        VARCHAR(80)    NOT NULL,
    device_type      VARCHAR(80)    NOT NULL,
    alert_type       VARCHAR(80)    NOT NULL,
    severity         VARCHAR(20)    NOT NULL CONSTRAINT CK_energy_alerts_severity
                         CHECK (severity IN ('low', 'medium', 'high', 'critical')),
    message          NVARCHAR(MAX)  NOT NULL,
    observed_power_w FLOAT          NULL CONSTRAINT CK_energy_alerts_observed CHECK (observed_power_w IS NULL OR observed_power_w >= 0),
    baseline_power_w FLOAT          NULL CONSTRAINT CK_energy_alerts_baseline CHECK (baseline_power_w IS NULL OR baseline_power_w >= 0),
    created_at       DATETIME2(3)   NOT NULL CONSTRAINT DF_energy_alerts_created DEFAULT SYSUTCDATETIME()
);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'idx_energy_alerts_detected_at' AND object_id = OBJECT_ID(N'dbo.energy_alerts'))
    CREATE INDEX idx_energy_alerts_detected_at ON dbo.energy_alerts (detected_at);
GO
