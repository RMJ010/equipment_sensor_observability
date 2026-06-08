# equipment-sensor-observability/data_generator/config.py

EQUIPMENT = ["EQP_001", "EQP_002", "EQP_003"]
SENSOR_TYPES = ["temperature", "pressure", "voltage", "current", "vibration"]

# Normal baseline ranges
BASELINES = {
    "temperature": {"mean": 65.0, "std": 5.0},
    "pressure": {"mean": 50.0, "std": 3.0},
    "voltage": {"mean": 220.0, "std": 5.0},
    "current": {"mean": 10.0, "std": 0.5},
    "vibration": {"mean": 1.5, "std": 0.3},
}

# Anomaly parameters (you can tweak later)
ANOMALY_PROB = 0.05   # 5% chance an anomaly occurs
ANOMALY_MULTIPLIER = {
    "temperature": 1.5,
    "pressure": 1.4,
    "voltage": 0.8,
    "current": 1.3,
    "vibration": 2.0,
}