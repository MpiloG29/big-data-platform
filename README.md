# IoT Streaming Data Platform

A fully containerised, end-to-end streaming data platform that ingests synthetic IoT sensor events, processes them with Apache Spark, stores aggregates in ClickHouse, transforms them with dbt, and surfaces everything through Grafana dashboards and Jupyter notebooks — all running locally with a single command.

---

## Architecture

```
IoT Devices (simulated)
        │
        ▼
┌───────────────┐
│ Data Generator│  20 devices · 5 locations · 3 sensor types
│  (producer.py)│  ~3 events/s · circadian patterns · spike anomalies
└──────┬────────┘
       │ Kafka topic: events.raw
       ▼
┌───────────────┐
│  Apache Kafka │  Confluent 7.6.1 · ZooKeeper · kafka-exporter
└──────┬────────┘
       │
       ▼
┌───────────────┐       ┌──────────────┐
│  Apache Spark │──────▶│    MinIO     │  Raw parquet  (s3a://datalake/raw/)
│  Structured   │       │  Data Lake   │  Curated parquet (s3a://datalake/curated/)
│  Streaming    │       └──────────────┘
└──────┬────────┘
       │ 1-min window aggregates
       ▼
┌───────────────┐
│  ClickHouse   │  analytics.device_metrics
│  (warehouse)  │  analytics.device_health_summary (via dbt)
└──────┬────────┘
       │
       ▼
┌───────────────┐     ┌──────────────┐
│ Apache Airflow│────▶│     dbt      │  Staging views → mart tables
│  Orchestrator │     └──────────────┘
└───────────────┘
       │
       ▼
┌──────────────────────────────────────┐
│  Grafana · Prometheus · cAdvisor     │  Dashboards · metrics · container stats
└──────────────────────────────────────┘
       │
       ▼
┌───────────────┐
│    Jupyter    │  IoT analysis notebook (6 sections)
└───────────────┘
```

---

## Stack

| Layer | Technology | Version |
|---|---|---|
| Message broker | Apache Kafka + ZooKeeper | Confluent 7.6.1 |
| Stream processing | Apache Spark Structured Streaming | 3.5.x |
| Orchestration | Apache Airflow | 2.9.1 |
| Data lake | MinIO (S3-compatible) | 2024-03 |
| Analytics warehouse | ClickHouse | 24.3 |
| Transformations | dbt-clickhouse | 1.7.2 |
| Monitoring | Prometheus + Grafana + cAdvisor | v2.52 / 10.4.2 |
| Notebooks | Jupyter scipy-notebook | latest |
| Runtime | Docker Compose | — |

---

## Repository layout

```
.
├── airflow/
│   ├── dags/streaming_demo.py      # hourly pipeline DAG
│   └── Dockerfile                  # Airflow + Java + PySpark
├── clickhouse/
│   ├── config/
│   │   ├── listen.xml              # bind on 0.0.0.0
│   │   └── prometheus.xml          # built-in metrics endpoint
│   └── init/01_create_tables.sql   # schema bootstrap
├── config/
│   ├── grafana/provisioning/       # auto-provisioned dashboard + datasource
│   └── prometheus/prometheus.yml   # scrape targets
├── data-generator/
│   ├── producer.py                 # IoT event simulation
│   └── Dockerfile
├── dbt/
│   ├── models/staging/             # stg_device_metrics view
│   ├── models/marts/               # device_health_summary table
│   └── profiles.yml
├── notebooks/
│   └── iot_analysis.ipynb          # exploratory analysis notebook
├── scripts/
│   └── start.ps1                   # one-shot startup helper
├── spark/
│   ├── jobs/stream_to_clickhouse.py
│   └── Dockerfile                  # Spark + S3A JARs
├── docker-compose.yml
└── .env.example
```

---

## Quick start

### Prerequisites

- Docker Desktop (with at least 8 GB RAM allocated)
- PowerShell (Windows) or bash (macOS/Linux)

### 1. Start the platform

```powershell
# Option A — helper script (waits for Airflow, auto-unpauses the DAG)
.\scripts\start.ps1

# Option B — manual
Copy-Item .env.example .env
docker compose up --build -d
```

First run downloads base images (~3 GB) and compiles the Spark and Airflow images. Expect 5–10 minutes on a cold start.

### 2. Service endpoints

| Service | URL | Credentials |
|---|---|---|
| Airflow | http://localhost:8080 | admin / admin |
| Grafana | http://localhost:3000 | admin / admin |
| Prometheus | http://localhost:9090 | — |
| Spark Master UI | http://localhost:8081 | — |
| MinIO Console | http://localhost:9001 | minioadmin / minioadmin123 |
| Jupyter | http://localhost:8888 | token: `data-platform` |
| cAdvisor | http://localhost:8088 | — |

### 3. Run the pipeline

The DAG is scheduled hourly and unpaused automatically. To run it immediately:

```powershell
docker exec bdp-airflow-scheduler airflow dags trigger streaming_demo_pipeline
```

Or open Airflow at http://localhost:8080, find `streaming_demo_pipeline`, and click **Trigger DAG**.

### 4. Verify data

```powershell
# Raw aggregates in ClickHouse
docker exec bdp-clickhouse clickhouse-client --password clickhouse `
  --query "SELECT event_type, count(), round(avg(avg_reading),2) FROM analytics.device_metrics GROUP BY event_type"

# Curated dbt mart
docker exec bdp-clickhouse clickhouse-client --password clickhouse `
  --query "SELECT * FROM analytics.device_health_summary ORDER BY metric_hour DESC LIMIT 20"

# MinIO — raw parquet files
# Open http://localhost:9001 → bucket: datalake → raw/events/
```

---

## Pipeline walkthrough

### 1. Data generation

`data-generator/producer.py` simulates 20 IoT devices across 5 locations:

| Location | Sensors |
|---|---|
| warehouse-a | 3 × temperature, 2 × humidity |
| warehouse-b | 3 × temperature, 1 × humidity |
| server-room | 2 × temperature |
| outdoor | 2 × temperature, 2 × humidity, 2 × pressure |
| factory-floor | 2 × temperature, 1 × humidity |

Each reading applies a circadian sine offset, per-device drift, Gaussian noise, and a 1% probability spike anomaly.

### 2. Airflow DAG — `streaming_demo_pipeline`

```
validate_kafka_clickhouse_minio
        │
        ▼
run_spark_stream_once
        │
        ▼
validate_recent_clickhouse_aggregates
        │
        ▼
build_dbt_models
```

- **Healthcheck** — confirms Kafka, ClickHouse, and MinIO are reachable before doing any work.
- **Spark job** — reads new Kafka events (from checkpoint), aggregates into 1-minute windows, writes raw parquet to MinIO and aggregates to ClickHouse.
- **Quality check** — asserts that recent aggregates exist and readings are within expected sensor ranges.
- **dbt build** — materialises the `device_health_summary` mart and runs column-level tests.

### 3. ClickHouse schema

```sql
-- Raw aggregates written by Spark
analytics.device_metrics (
    window_start DateTime,
    device_id    String,
    event_type   LowCardinality(String),   -- temperature | humidity | pressure
    location     LowCardinality(String),
    events       UInt64,
    avg_reading  Float64,
    min_reading  Float64,
    max_reading  Float64
) ENGINE = ReplacingMergeTree ORDER BY (window_start, device_id, event_type);

-- dbt mart with health classification
analytics.device_health_summary (
    metric_hour    DateTime,
    device_id      String,
    event_type     String,
    location       String,
    health_status  String,    -- healthy | warning | critical
    total_events   UInt64,
    avg_reading    Float64,
    min_reading    Float64,
    max_reading    Float64
)
```

### 4. Monitoring

Prometheus scrapes three targets:

- **kafka-exporter** (`:9308`) — consumer lag, topic message rates, broker count
- **ClickHouse** (`:9363`) — built-in metrics endpoint
- **cAdvisor** (`:8080`) — per-container CPU, memory, network

The provisioned Grafana dashboard (`Big Data Platform Overview`) shows fleet throughput, pipeline metrics, and container resource usage.

### 5. Jupyter analysis

Open http://localhost:8888 (token: `data-platform`) and run `work/iot_analysis.ipynb`:

| Section | Description |
|---|---|
| 1. Fleet overview | Event counts and reading ranges per device |
| 2. Time-series | Per-sensor rolling averages over last 2 hours |
| 3. Health status | Stacked bar chart: healthy / warning / critical per device |
| 4. Hourly heatmap | Temperature by location over last 24 hours |
| 5. Anomaly detection | Z-score flagging (> 3σ) over last 6 hours |
| 6. Raw sample | Latest 50 events from ClickHouse |

---

## Configuration

All secrets and tunables live in `.env` (created from `.env.example` on first start):

```env
AIRFLOW_UID=50000
POSTGRES_USER=airflow
POSTGRES_PASSWORD=airflow
CLICKHOUSE_DB=analytics
CLICKHOUSE_USER=default
CLICKHOUSE_PASSWORD=clickhouse
MINIO_ROOT_USER=minioadmin
MINIO_ROOT_PASSWORD=minioadmin123
KAFKA_TOPIC=events.raw
```

---

## Stopping the platform

```powershell
docker compose down          # stop containers, keep volumes
docker compose down -v       # stop containers and delete all data
```

---

## Extending the platform

| Goal | Where to start |
|---|---|
| Add a new sensor type | `data-generator/producer.py` → `DEVICES` dict; update `dbt/models/staging/schema.yml` accepted values |
| Add dbt tests or models | `dbt/models/` |
| Add a Grafana panel | Edit `config/grafana/provisioning/dashboards/platform-overview.json` |
| Add a Prometheus exporter | Add a service to `docker-compose.yml` and a scrape job to `config/prometheus/prometheus.yml` |
| Persist Spark checkpoint across restarts | Already configured — checkpoint lives in `spark/jobs/.checkpoint/` (volume-mounted) |
| Scale Spark workers | `docker compose up -d --scale spark-worker=3` |
