# Real‑Time Equipment Sensor Anomaly Observability Platform

A **real‑time observability platform** for semiconductor‑style manufacturing equipment that detects abnormal sensor behavior in streaming data.  
Built with **Kafka + Apache Flink + Snowflake + Power BI**.

![Concept: Sensor events → Kafka → Flink → Snowflake → Power BI dashboard](placeholder-architecture.jpg)

---

## 🎯 Project goal

Simulate **equipment sensor data** from manufacturing machines (e.g., temperature, pressure, voltage, current, vibration) and build a **Kafka → Flink → Snowflake → Power BI** pipeline that:

- Continuously ingests sensor events,
- Computes rolling metrics and anomaly flags,
- Stores results in Snowflake,
- Visualizes real‑time equipment health and anomalies in Power BI.

This project is designed to be:
- **Beginner‑friendly** (no prior Kafka/Flink experience assumed),  
- **End‑to‑end** (from data generation to dashboard),  
- and **interview‑ready** (clearly demonstrates real‑time data engineering, ML‑ready design, and analytics).

---

## 📦 Folder structure

```text
equipment-sensor-observability/
├── data_generator/
│   ├── sensor_simulator.py
│   └── config.py
├── kafka/
│   └── docker-compose.yml
├── flink/
│   ├── requirements.txt
│   └── sensor_stream_processor.py
├── snowflake/
│   └── create_tables.sql
└── docs/
    └── README.md
```

---

## 🧩 Technologies used

- **Kafka** – Message bus for real‑time sensor events.
- **Apache Flink** – Stream processing engine (PyFlink).
- **Snowflake** – Cloud data warehouse for storing processed metrics.
- **Power BI** – Dashboard layer for real‑time analytics.
- **Python** – Data generation, Kafka producer, and (later) ML models.

---

## 🚀 Step‑by‑step setup

### 1. Spin up Kafka locally

1. Install Docker: https://docs.docker.com/get‑docker/
2. Navigate to the Kafka folder:

   ```bash
   cd equipment-sensor-observability/kafka
   docker-compose up -d
   ```

3. Confirm Kafka is running on `localhost:9092`.

---

### 2. Run the sensor data generator

1. Edit `data_generator/config.py` if you want to change equipment IDs or sensor types.
2. Install dependencies:

   ```bash
   pip install kafka-python
   ```

3. Start the simulator:

   ```bash
   cd equipment-sensor-observability/data_generator
   python sensor_simulator.py
   ```

This will send sensor events to Kafka topic `equipment_sensors_raw` every 2 seconds.

---

### 3. Run the Flink streaming processor (PyFlink)

1. Install Flink and PyFlink (see: https://nightlies.apache.org/flink/flink‑docs‑stable/).
2. Install Python requirements:

   ```bash
   cd equipment-sensor-observability/flink
   pip install -r requirements.txt
   ```

3. Run the Flink Python job:

   ```bash
   python sensor_stream_processor.py
   ```

This script:
- Reads from Kafka topic `equipment_sensors_raw`,  
- Adds a simple `is_anomaly` flag,  
- and prints results (later you can extend it to write to Snowflake).

---

### 4. Prepare Snowflake tables

1. Create a **Snowflake trial account** if you don’t have one: https://signup.snowflake.com/
2. Run the SQL script:

   ```sql
   -- In Snowflake Web UI or SnowSQL

   CREATE DATABASE EQUIPMENT_SENSOR_DB;
   CREATE SCHEMA RAW;
   CREATE SCHEMA PROCESSED;

   CREATE TABLE RAW.EQUIPMENT_SENSOR_RAW (
       timestamp TIMESTAMP,
       equipment_id VARCHAR,
       sensor_type VARCHAR,
       value DOUBLE,
       status VARCHAR
   );

   CREATE TABLE PROCESSED.EQUIPMENT_SENSOR_ANOMALY (
       timestamp TIMESTAMP,
       equipment_id VARCHAR,
       sensor_type VARCHAR,
       value DOUBLE,
       status VARCHAR,
       is_anomaly INTEGER,
       anomaly_score DOUBLE
   );

   CREATE TABLE PROCESSED.EQUIPMENT_METRICS (
       equipment_id VARCHAR,
       sensor_type VARCHAR,
       metric_type VARCHAR,
       metric_value DOUBLE,
       window_start TIMESTAMP,
       window_end TIMESTAMP
   );
   ```

Later, you can extend the Flink job to write to these tables using the **Snowflake Kafka connector** or **Snowflake‑Flink connector**.

---

### 5. Connect Power BI (optional but strongly recommended)

1. In Snowflake, create an **integration** or use an existing one to connect to Power BI.
2. In Power BI Desktop:
   - Get data → Snowflake → enter your Snowflake URL and credentials.
   - Load the `PROCESSED.EQUIPMENT_SENSOR_ANOMALY` table.
3. Build a dashboard with:
   - **Real‑time charts** of sensor values over time,
   - **Filters** by `equipment_id` and `sensor_type`,
   - **KPIs** such as:
     - Total events per minute,
     - Number of anomalies,
     - % of anomalies by machine.

---

## 📊 Key outputs you can showcase

- A **running Kafka topic** with real‑time sensor events.
- A **Flink streaming job** that computes rolling metrics and anomaly flags.
- A **Snowflake schema** for `RAW` and `PROCESSED` sensor data.
- A **Power BI dashboard** visualizing equipment health and anomalies in near real‑time.

---

## 📝 Resume‑style description (how to talk about this project)

You can describe this project in interviews and on your resume like this:

> **Real‑Time Equipment Sensor Anomaly Observability Platform**  
> § Built a real‑time data pipeline using **Kafka + Apache Flink + Snowflake** to simulate and ingest semiconductor‑style manufacturing equipment sensor data (`temperature`, `pressure`, `voltage`, `current`, `vibration`) as events.  
> § Implemented **streaming transformations** (rolling windows, aggregations) and a **rule‑based anomaly‑detection layer** in Flink to flag abnormal behavior, exposing `is_anomaly` and `anomaly_score` columns.  
> § Stored processed data in **Snowflake** and connected **Power BI** to create a live dashboard visualizing equipment health, sensor‑level KPIs, and anomaly trends.  
> § Designed the system to be extensible by **future ML models** (e.g., Isolation Forest, autoencoder) for advanced anomaly detection without changing the core pipeline.  

---

## 🧠 Learning outcomes

By completing this project, you will:

- Understand **real‑time streaming concepts** (Kafka, Flink, event time).
- Learn how to **simulate industrial sensor data** programmatically.
- Gain experience with **end‑to‑end data pipelines** (generation → ingestion → processing → storage → visualization).
- Build a **concrete portfolio project** that clearly differentiates you from candidates who only do batch analytics.

---

## 🛠️ Extending this project (stretch ideas)

- Replace the simple `CASE`‑based anomaly flag with an **Isolation Forest** or **autoencoder** model in Flink or an external service.
- Add **alerting logic** (e.g., email or Slack alerts when `is_anomaly = 1` for 3 consecutive windows).
- Integrate **log data** (e.g., machine status logs) alongside sensor data to enrich context.
- Measure **latency** and **throughput** of the pipeline and document performance metrics.

---

## 📄 License

MIT License – feel free to reuse, modify, and showcase this project in your portfolio and interviews.


## Workflow

Overall workflow (text version)
Sensor Data Generator (Python script)
→ produces sensor events and sends them to Kafka.

Kafka (message broker)
→ receives events from the generator and stores them in a topic,
→ Flink reads from that topic.

Apache Flink (stream processor)
→ reads raw events from Kafka,
→ computes rolling metrics and anomaly flags,
→ outputs enriched events.

Snowflake (data warehouse)
→ receives processed events from Flink,
→ stores them in structured tables.

Power BI (dashboard)
→ reads tables from Snowflake,
→ visualizes real‑time KPIs and anomalies.



## Input and Output

Step‑by‑step flow (with inputs / outputs)
A) Sensor Data Generator
What it is:
Python script (sensor_simulator.py) that simulates equipment sensors.

Inputs (config / setup):

Config file config.py:

List of EQUIPMENT IDs (e.g., ["EQP_001", "EQP_002"]).

List of SENSOR_TYPES (e.g., ["temperature", "pressure", "voltage", "current", "vibration"]).

Baseline distributions for each sensor (mean, std).

Anomaly probability and multipliers.

Internal logic:

Randomly picks an equipment_id and sensor_type.

Samples a value from a normal distribution.

With a small probability, applies an anomaly multiplier (e.g., 1.5× for temperature).

Assigns a status (e.g., "OK" or "ERROR").

Event structure (single record):

json
{
  "timestamp": "2026-05-05T17:40:00Z",
  "equipment_id": "EQP_001",
  "sensor_type": "temperature",
  "value": 72.3,
  "status": "OK"
}
Output:

Kafka message per event (JSON string) sent to topic equipment_sensors_raw.

B) Kafka (message broker)
What it is:
Kafka cluster (local via Docker) that acts as the message bus.

Inputs:

Messages from the sensor generator (Python producer).

Each message:

Topic: equipment_sensors_raw

Value: JSON string of a sensor event.

No explicit key used (can be added later if needed).

Internal behavior:

Stores messages in the topic in order (by time).

Allows multiple consumers (e.g., Flink, debug consumers).

Outputs:

A stream of sensor events that can be read by:

Flink job (primary consumer),

Optional debug / monitoring tools.

C) Apache Flink (stream processor)
What it is:
Flink job (sensor_stream_processor.py) that reads Kafka and enriches events.

Inputs:

Stream from Kafka topic equipment_sensors_raw.

Each record:

Fields: timestamp, equipment_id, sensor_type, value, status.

Flink internal logic (simplified):

Parse JSON into structured rows.

Optionally group by:

equipment_id + sensor_type over time windows (e.g., 1‑minute tumbling windows).

Compute:

Simple rolling metrics: avg(value), min(value), max(value).

Apply anomaly‑flag rules such as:

sql
CASE
  WHEN sensor_type = 'temperature' AND value > 70 THEN 1
  WHEN sensor_type = 'pressure' AND value > 55 THEN 1
  WHEN sensor_type = 'voltage' AND value < 200 THEN 1
  WHEN sensor_type = 'voltage' AND value > 240 THEN 1
  WHEN sensor_type = 'vibration' AND value > 3.0 THEN 1
  ELSE 0
END AS is_anomaly
Optional future:

Call an external model (or UDF) to produce anomaly_score (e.g., 0.0–1.0).

Output records (after Flink):

json
{
  "timestamp": "2026-05-05T17:40:00Z",
  "equipment_id": "EQP_001",
  "sensor_type": "temperature",
  "value": 72.3,
  "status": "OK",
  "is_anomaly": 1,
  "anomaly_score": 0.85   -- optional, for later ML
}
Where Flink sends this:

For now, you can print to console for learning.

Later, you will sink to Snowflake (via Snowflake‑Flink connector or Kafka‑to‑Snowflake connector).

D) Snowflake (data warehouse)
What it is:
Snowflake tables that store both raw and processed data.

Inputs:

From Kafka or Flink (once you set up connectors):

Raw table input:

Schema: timestamp, equipment_id, sensor_type, value, status.

This is essentially what Kafka sends before Flink touches it (optional, for debugging).

Processed table input:

Schema: timestamp, equipment_id, sensor_type, value, status, is_anomaly, anomaly_score.

This is Flink‑enriched events.

Internal behavior:

Snowflake ingests data in micro‑batches or streaming (via Snowpipe / Kafka‑connector).

You can run SQL queries over time‑based windows.

Outputs (logical tables in Snowflake):

RAW.EQUIPMENT_SENSOR_RAW

Raw events from Kafka (no transforms).

PROCESSED.EQUIPMENT_SENSOR_ANOMALY

Events with is_anomaly and anomaly_score.

PROCESSED.EQUIPMENT_METRICS (optional)

Aggregated metrics like:

average temperature per machine,

anomaly counts per hour.

These tables become the “data model” for Power BI.

E) Power BI (dashboard)
What it is:
Power BI report that reads tables from Snowflake.

Inputs:
Connection to Snowflake:
Tables:
PROCESSED.EQUIPMENT_SENSOR_ANOMALY
Optionally: PROCESSED.EQUIPMENT_METRICS
Each row from Snowflake:

timestamp, equipment_id, sensor_type, value, status, is_anomaly, anomaly_score.

Power BI logic:
Set timestamp column as Date/Time.

Create measures such as:
Total Events = COUNTROWS('EQUIPMENT_SENSOR_ANOMALY')

Anomaly Count = CALCULATE(COUNTROWS('EQUIPMENT_SENSOR_ANOMALY'), 'EQUIPMENT_SENSOR_ANOMALY'[is_anomaly] = 1)

Anomaly Ratio = DIVIDE([Anomaly Count], [Total Events])

Build visuals:
Line charts of value over timestamp by sensor_type.
Bar charts of Anomaly Count by equipment_id.
Cards showing Anomaly Ratio and Max Anomaly Score.

Output:
Interactive Power BI dashboard showing:
Real‑time (or near‑real‑time) charts and KPIs,
Filters by equipment_id and sensor_type.



## ASCII Flowchart

Sensor Data Generator (Python)
      ↓
      ↓ JSON sensor events
      ↓
   Kafka Topic: equipment_sensors_raw
      ↓
      ↓ Streaming events
      ↓
   Apache Flink
      ↘
      → Compute rolling metrics (avg/min/max)
      → Apply anomaly rules → is_anomaly / anomaly_score
      ↓
      ↓ Enriched events
      ↓
   Snowflake
      → RAW.EQUIPMENT_SENSOR_RAW (optional raw storage)
      → PROCESSED.EQUIPMENT_SENSOR_ANOMALY (flagged events)
      → PROCESSED.EQUIPMENT_METRICS (aggregates)
      ↓
      ↓ SQL tables
      ↓
   Power BI
      → Real‑time dashboard:
         - KPIs, charts, anomaly counts, health metrics




•	Develop, deploy, and maintain SQL Server Integration Services (SSIS) packages to support ETL processes, data migration activities, and integration between enterprise applications and databases. 
•	Design and optimize SQL queries, stored procedures, views, and SSIS workflows to improve data processing performance, ensure data integrity, and support business reporting requirements.
•	Monitor and troubleshot database and SSIS job failures, performed root cause analysis, and implemented corrective actions to maintain system reliability and ensure successful data delivery across environments.

