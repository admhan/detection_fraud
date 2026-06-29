# Fraud Detection Pipeline

A real-time fraud detection system built with **Apache Kafka**, **PySpark Structured Streaming**, and a **Streamlit** live dashboard. The pipeline ingests 50 payment transactions per second, applies three fraud detection rules, and emits alerts to the console, Parquet files, and a Kafka output topic — all visible live in the dashboard.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                         Docker Network                              │
│                                                                     │
│   ┌────────────┐     ┌───────────────┐    ┌──────────────────────┐ │
│   │ Zookeeper  │────▶│     Kafka     │    │    Spark Master      │ │
│   │ :2181      │     │ :9092         │    │    :8080 / :7077     │ │
│   └────────────┘     │  transactions │    └──────────┬───────────┘ │
│                      │  fraud-alerts │               │             │
│                      └──────┬────────┘    ┌──────────▼───────────┐ │
│                             │             │    Spark Worker       │ │
│                             │             │    :8081              │ │
│                             │             └──────────────────────┘ │
└─────────────────────────────┼───────────────────────────────────────┘
                              │
        ┌─────────────────────▼──────────────────────┐
        │          Host Machine (localhost)           │
        │                                            │
        │  producer/producer.py                      │
        │    └─▶ topic: transactions  (50 tx/sec)    │
        │                                            │
        │  spark/streaming_job.py (spark-submit)     │
        │    ├─▶ Rule 1: HIGH_AMOUNT      ─┐         │
        │    ├─▶ Rule 2: HIGH_FREQUENCY    ├─▶ ──────┼──▶ Parquet (output/)
        │    └─▶ Rule 3: MULTIPLE_LOCS   ─┘    ──────┼──▶ Kafka fraud-alerts
        │                                       ──────┼──▶ Console stdout
        │  dashboard/app.py (streamlit)               │
        │    └─▶ Reads Parquet → live UI :8501        │
        └────────────────────────────────────────────┘
```

---

## Prerequisites

| Tool | Version | Notes |
|---|---|---|
| Docker + Docker Compose | 29.5+ / v5+ | Runs Kafka, Zookeeper, Spark |
| Python | 3.9+ | Producer + dashboard |
| Java | 11 or 17 (or 22) | Required by PySpark |
| Apache Spark | 3.5.0 | `spark-submit` must be on `PATH` or use full path |

---

## Quick Start

### 1. Clone and enter the project

```bash
git clone <repo-url>
cd fraud-detection
```

### 2. Start Docker infrastructure

```bash
docker compose up -d
```

Wait ~30 seconds for all four services to become healthy:

```bash
docker compose ps
```

Expected output — all services `(healthy)`:

```
NAME           IMAGE                             STATUS
kafka          confluentinc/cp-kafka:7.5.0       Up X minutes (healthy)
spark-master   apache/spark:3.5.0                Up X minutes (healthy)
spark-worker   apache/spark:3.5.0                Up X minutes (healthy)
zookeeper      confluentinc/cp-zookeeper:7.5.0   Up X minutes (healthy)
```

### 3. Install Python dependencies

```bash
# Producer
pip install -r producer/requirements.txt

# Dashboard
pip install -r dashboard/requirements.txt
```

### 4. Start the Kafka producer

```bash
# Runs indefinitely at 50 tx/sec
python3 producer/producer.py

# Or for a fixed duration (e.g. 120 seconds)
python3 producer/producer.py 120
```

### 5. Run the Spark streaming job

> **Apple Silicon (arm64):** use `--packages` to pull the Kafka connector JAR.

```bash
PYSPARK_PYTHON=python3 ~/Library/Python/3.9/bin/spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  spark/streaming_job.py
```

For a fixed duration (e.g. 60 seconds for testing):

```bash
PYSPARK_PYTHON=python3 ~/Library/Python/3.9/bin/spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  spark/streaming_job.py 60
```

### 6. Launch the Streamlit dashboard

```bash
streamlit run dashboard/app.py
```

Open **http://localhost:8501** in your browser. The dashboard auto-refreshes every 5 seconds.

---

## Fraud Detection Rules

### Rule 1 — High Amount (`HIGH_AMOUNT`)

| Condition | `amount > 1000` |
|---|---|
| Sink output mode | `append` |
| Parquet folder | `output/fraud_alerts/r1_high_value/` |
| Schema | `user_id, transaction_id, amount, currency, timestamp, location, method, fraud_type, detected_at` |

Flags any single transaction where the amount exceeds €1,000. Applied directly as a filter — no windowing required.

---

### Rule 2 — High Frequency (`HIGH_FREQUENCY`)

| Condition | `count(transactions) > 3` per user within a **1-minute** tumbling window |
|---|---|
| Watermark | 30 seconds |
| Sink output mode | `update` (foreachBatch → append) |
| Parquet folder | `output/fraud_alerts/r2_high_frequency/` |
| Schema | `user_id, count, fraud_type, window_start, window_end, detected_at` |

Detects card-testing or brute-force attacks where a user submits more than 3 transactions in any rolling 60-second window.

---

### Rule 3 — Multiple Locations (`MULTIPLE_LOCATIONS`)

| Condition | `approx_count_distinct(location) > 2` per user within a **5-minute** tumbling window |
|---|---|
| Watermark | 1 minute |
| Sink output mode | `update` (foreachBatch → append) |
| Parquet folder | `output/fraud_alerts/r3_multi_location/` |
| Schema | `user_id, location_count, fraud_type, window_start, window_end, detected_at` |

Uses HyperLogLog (`approx_count_distinct`) to detect when the same user appears to transact from more than 2 geographically distinct cities within 5 minutes — a strong signal for stolen credentials or account takeover.

---

## Output

### Console (stdout)

Fraud alerts printed in real time by Spark to the terminal running `spark-submit`. Rule 1 uses `append` mode; Rules 2 and 3 use `update` mode so windows re-emit as new events arrive.

```
-------------------------------------------
Batch: 3
-------------------------------------------
+-------+--------------+---------+--------+-------------------+-----------+---------+-----------+-------------------+
|user_id|transaction_id|  amount |currency|          timestamp|   location|   method| fraud_type|        detected_at|
+-------+--------------+---------+--------+-------------------+-----------+---------+-----------+-------------------+
|  u1021|   t-0001203  |2341.50  |     EUR|2026-06-29 09:02:11|  Portland | apple_pay|HIGH_AMOUNT|2026-06-29 09:02:12|
+-------+--------------+---------+--------+-------------------+-----------+---------+-----------+-------------------+
```

### Parquet Files

Written to `output/fraud_alerts/` with one subfolder per rule:

```
output/fraud_alerts/
├── r1_high_value/          # HIGH_AMOUNT alerts
│   └── part-*.snappy.parquet
├── r2_high_frequency/      # HIGH_FREQUENCY alerts
│   └── part-*.snappy.parquet
└── r3_multi_location/      # MULTIPLE_LOCATIONS alerts
    └── part-*.snappy.parquet
```

Read with pandas:

```python
import pandas as pd, glob

df = pd.concat(
    [pd.read_parquet(f) for f in glob.glob("output/fraud_alerts/**/*.parquet", recursive=True)],
    ignore_index=True
)
print(df.shape)   # (rows, cols)
```

### Kafka Topic `fraud-alerts`

All three rules publish JSON messages to the `fraud-alerts` topic, keyed by `user_id`. Consume with:

```bash
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic fraud-alerts \
  --from-beginning
```

---

## Live Dashboard

The Streamlit dashboard (`dashboard/app.py`) reads the Parquet files directly and displays:

- **KPI cards** — Total alerts · Most targeted user · Most common fraud type
- **Bar chart** — Alert count broken down by rule type
- **Line chart** — Alerts per minute over time (all three fraud types)
- **Table** — Last 20 fraud alerts with user, amount, rule, and timestamp

Auto-refreshes every **5 seconds**.

### Screenshot

> Dashboard running at **http://localhost:8501**

![Dashboard screenshot](output/dashboard_screenshot.png)

---

## Project Structure

```
fraud-detection/
├── docker-compose.yml          # Zookeeper + Kafka + Spark Master + Worker
├── README.md
│
├── producer/
│   ├── producer.py             # Kafka producer — 50 tx/sec, 51 simulated users
│   └── requirements.txt        # kafka-python, faker
│
├── spark/
│   └── streaming_job.py        # PySpark Structured Streaming — 3 fraud rules, 3 sinks
│
├── dashboard/
│   ├── app.py                  # Streamlit live dashboard (auto-refresh every 5s)
│   └── requirements.txt        # streamlit, plotly, pandas, pyarrow
│
└── output/
    ├── fraud_alerts/
    │   ├── r1_high_value/      # Parquet — HIGH_AMOUNT
    │   ├── r2_high_frequency/  # Parquet — HIGH_FREQUENCY
    │   └── r3_multi_location/  # Parquet — MULTIPLE_LOCATIONS
    ├── checkpoints/            # Spark streaming checkpoints
    └── sample_logs.txt         # Sample console output from a 60-second run
```

---

## Tear Down

```bash
# Stop all containers
docker compose down

# Also remove volumes (clears Kafka data)
docker compose down -v
```

---

## Tech Stack

| Component | Technology |
|---|---|
| Message broker | Apache Kafka 7.5 (Confluent) |
| Stream processing | PySpark Structured Streaming 3.5.0 |
| Fraud rule engine | Spark SQL / DataFrame API |
| Storage | Apache Parquet (snappy compression) |
| Dashboard | Streamlit + Plotly |
| Infrastructure | Docker Compose (arm64 / amd64) |
| Language | Python 3.9 |
