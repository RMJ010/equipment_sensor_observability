import json
import random
import time
from datetime import datetime, UTC
from kafka import KafkaProducer

EQUIPMENT = ["EQP_001", "EQP_002", "EQP_003"]
SENSOR_TYPES = ["temperature", "pressure", "voltage", "current", "vibration"]

BASELINES = {
    "temperature": {"mean": 65.0, "std": 5.0},
    "pressure": {"mean": 50.0, "std": 3.0},
    "voltage": {"mean": 220.0, "std": 5.0},
    "current": {"mean": 10.0, "std": 0.5},
    "vibration": {"mean": 1.5, "std": 0.3},
}

def generate_sensor_value(sensor_type):
    b = BASELINES[sensor_type]
    return round(max(0.0, random.normalvariate(b["mean"], b["std"])), 2)

def generate_event():
    sensor_type = random.choice(SENSOR_TYPES)
    return {
        "timestamp": datetime.now(UTC).isoformat(),
        "equipment_id": random.choice(EQUIPMENT),
        "sensor_type": sensor_type,
        "value": generate_sensor_value(sensor_type),
        "status": "ERROR" if random.random() < 0.02 else "OK",
    }

producer = KafkaProducer(
    bootstrap_servers=["127.0.0.1:29093"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    retries=10,
    request_timeout_ms=10000,
    api_version_auto_timeout_ms=10000,
    max_block_ms=10000,
)

TOPIC = "equipment_sensors_raw"

print("Starting sensor simulator...")
while True:
    event = generate_event()
    future = producer.send(TOPIC, value=event)
    future.get(timeout=10)
    print(f"Sent: {event}")
    time.sleep(2)