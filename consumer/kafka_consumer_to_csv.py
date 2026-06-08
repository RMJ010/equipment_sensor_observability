import csv
import json
import os
from datetime import datetime
from kafka import KafkaConsumer

BOOTSTRAP_SERVERS = "127.0.0.1:29093"
TOPIC = "equipment_sensors_raw"
GROUP_ID = "sensor_csv_writer"
OUTPUT_DIR = "output"
OUTPUT_FILE = os.path.join(OUTPUT_DIR, "sensor_events_processed.csv")

os.makedirs(OUTPUT_DIR, exist_ok=True)

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=[BOOTSTRAP_SERVERS],
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    group_id=GROUP_ID,
    value_deserializer=lambda v: v.decode("utf-8"),
)

def flag_anomaly(event):
    sensor_type = event["sensor_type"]
    value = float(event["value"])
    return int(
        (sensor_type == "temperature" and value > 70) or
        (sensor_type == "pressure" and value > 55) or
        (sensor_type == "voltage" and (value < 200 or value > 240)) or
        (sensor_type == "vibration" and value > 3.0)
    )

file_exists = os.path.exists(OUTPUT_FILE)

with open(OUTPUT_FILE, "a", newline="") as f:
    writer = csv.DictWriter(
        f,
        fieldnames=[
            "timestamp",
            "equipment_id",
            "sensor_type",
            "value",
            "status",
            "is_anomaly",
            "processed_at",
        ],
    )
    if not file_exists:
        writer.writeheader()

    print(f"Consuming from {TOPIC} on {BOOTSTRAP_SERVERS} ...")
    try:
        for message in consumer:
            event = json.loads(message.value)
            event["is_anomaly"] = flag_anomaly(event)
            row = {
                "timestamp": event["timestamp"],
                "equipment_id": event["equipment_id"],
                "sensor_type": event["sensor_type"],
                "value": event["value"],
                "status": event["status"],
                "is_anomaly": event["is_anomaly"],
                "processed_at": datetime.utcnow().isoformat(),
            }
            writer.writerow(row)
            f.flush()
            print(f"Processed: {row}")
    except KeyboardInterrupt:
        print("Stopped by user")
    finally:
        consumer.close()