-- equipment-sensor-observability/snowflake/create_tables.sql

CREATE DATABASE EQUIPMENT_SENSOR_DB;
CREATE SCHEMA RAW;
CREATE SCHEMA PROCESSED;

-- Raw events (if you want to land directly from Kafka)
CREATE TABLE RAW.EQUIPMENT_SENSOR_RAW (
    timestamp TIMESTAMP,
    equipment_id VARCHAR,
    sensor_type VARCHAR,
    value DOUBLE,
    status VARCHAR
);

-- Processed anomaly‑flagged table
CREATE TABLE PROCESSED.EQUIPMENT_SENSOR_ANOMALY (
    timestamp TIMESTAMP,
    equipment_id VARCHAR,
    sensor_type VARCHAR,
    value DOUBLE,
    status VARCHAR,
    is_anomaly INTEGER,
    anomaly_score DOUBLE -- you can add later from ML model
);

-- Optional: aggregated metrics table
CREATE TABLE PROCESSED.EQUIPMENT_METRICS (
    equipment_id VARCHAR,
    sensor_type VARCHAR,
    metric_type VARCHAR, -- e.g., 'avg', 'stddev'
    metric_value DOUBLE,
    window_start TIMESTAMP,
    window_end TIMESTAMP
);