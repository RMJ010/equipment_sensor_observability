# equipment-sensor-observability/flink/sensor_stream_processor.py

# This is a high‑level sketch; you’ll need to adapt to your exact Flink env.
# In practice you can run this via PyFlink on Flink cluster or local.

from pyflink.table import TableEnvironment, EnvironmentSettings
from pyflink.table.expressions import col, lit
from pyflink.table.types import DataTypes
from pyflink.table.udf import udf

import json

# Simplified table schema
schema = DataTypes.ROW([
    DataTypes.FIELD("timestamp", DataTypes.TIMESTAMP()),
    DataTypes.FIELD("equipment_id", DataTypes.STRING()),
    DataTypes.FIELD("sensor_type", DataTypes.STRING()),
    DataTypes.FIELD("value", DataTypes.DOUBLE()),
    DataTypes.FIELD("status", DataTypes.STRING())
])

value_type_info = DataTypes.ROW(
    [schema],
    ["value"]
)

def create_flink_env():
    settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
    t_env = TableEnvironment.create(settings)
    return t_env

def create_kafka_source():
    # You’ll need to adapt this to your Flink setup (e.g., Confluent / your own broker).
    # Example SQL DDL (you can run this in t_env.execute_sql(...)):
    return """
    CREATE TABLE equipment_sensor_stream (
        timestamp TIMESTAMP(3),
        equipment_id STRING,
        sensor_type STRING,
        value DOUBLE,
        status STRING
    ) WITH (
        'connector' = 'kafka',
        'topic' = 'equipment_sensors_raw',
        'properties.bootstrap.servers' = 'localhost:9092',
        'properties.group.id' = 'sensor_processor',
        'format' = 'json'
    )
    """

def create_anomaly_flag():
    # Simple rule: high if value > 70 for temperature or > 55 for pressure
    return """
    SELECT
        timestamp,
        equipment_id,
        sensor_type,
        value,
        status,
        CASE
            WHEN sensor_type = 'temperature' AND value > 70 THEN 1
            WHEN sensor_type = 'pressure' AND value > 55 THEN 1
            WHEN sensor_type = 'voltage' AND value < 200 THEN 1
            WHEN sensor_type = 'voltage' AND value > 240 THEN 1
            WHEN sensor_type = 'vibration' AND value > 3.0 THEN 1
            ELSE 0
        END as is_anomaly
    FROM equipment_sensor_stream
    """

def main():
    t_env = create_flink_env()

    # Create Kafka source table
    kafka_ddl = create_kafka_source()
    t_env.execute_sql(kafka_ddl)

    # Compute anomaly‑flagged stream
    anomalous = t_env.sql_query(create_anomaly_flag())

    # For now, print to console (later you’ll sink to Snowflake)
    anomalous.execute().print()

if __name__ == "__main__":
    main()