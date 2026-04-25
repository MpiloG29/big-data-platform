# Big Data Platform

This repository is now scaffolded as a local, containerized big data platform inspired by the architecture in your diagram. It gives you a practical starter stack for streaming ingestion, orchestration, processing, storage, and observability with room to extend toward a fuller production-grade platform.

## What is included

- Apache Kafka for real-time event ingestion
- Apache Spark for stream processing
- Apache Airflow for orchestration
- MinIO as an S3-compatible data lake
- ClickHouse as the analytics warehouse
- Grafana and Prometheus for monitoring
- Jupyter notebooks for exploration
- Docker Compose for local platform orchestration
- A synthetic IoT event producer
- A sample Airflow DAG that triggers a Spark streaming job
- An output quality check against ClickHouse aggregates
- A `dbt` transformation layer for curated analytics models
- A provisioned Grafana dashboard backed by Prometheus and cAdvisor

## Repository layout

```text
.
|-- airflow/
|   |-- dags/
|   `-- Dockerfile
|-- clickhouse/
|   `-- init/
|-- config/
|   |-- grafana/
|   `-- prometheus/
|-- data-generator/
|-- notebooks/
|-- scripts/
|-- spark/
|   |-- jobs/
|   `-- Dockerfile
|-- docker-compose.yml
`-- .env.example
```

## Platform flow

1. `data-generator` publishes synthetic sensor events into Kafka topic `events.raw`.
2. Airflow runs the `streaming_demo_pipeline` DAG on schedule.
3. The DAG launches the PySpark job in [spark/jobs/stream_to_clickhouse.py](/C:/Users/User/OneDrive/Desktop/big-data-platform/spark/jobs/stream_to_clickhouse.py).
4. Spark reads events from Kafka, aggregates them by device and time window, and writes results into ClickHouse.
5. Airflow validates that recent ClickHouse aggregates exist and remain within sensible bounds.
6. Airflow runs `dbt build` to materialize curated ClickHouse models for analytics.
7. Grafana visualizes container health and resource usage through Prometheus and cAdvisor.
8. MinIO and Jupyter round out the platform for lake storage and analysis.

## Quick start

### 1. Prerequisites

- Docker Desktop
- At least 8 GB of RAM available to Docker

### 2. Start the platform

```powershell
Copy-Item .env.example .env
docker compose up --build -d
```

Or use the helper script:

```powershell
.\scripts\start.ps1
```

### 3. Open the services

- Airflow: http://localhost:8080
  - Username: `admin`
  - Password: `admin`
- Grafana: http://localhost:3000
  - Username: `admin`
  - Password: `admin`
- Prometheus: http://localhost:9090
- cAdvisor: http://localhost:8088
- MinIO Console: http://localhost:9001
- Jupyter: http://localhost:8888
  - Token: `data-platform`
- Spark Master UI: http://localhost:8081

### 4. Trigger the demo pipeline

Once the stack is healthy:

1. Open Airflow.
2. Enable `streaming_demo_pipeline`.
3. Trigger a DAG run.
4. Query ClickHouse to inspect aggregates:

```powershell
docker exec -it bdp-clickhouse clickhouse-client --query "SELECT * FROM analytics.device_metrics ORDER BY window_start DESC LIMIT 20"
```

### 5. Inspect the dashboard

After Grafana starts, open the provisioned `Big Data Platform Overview` dashboard to see:

- Prometheus and cAdvisor health
- per-container CPU usage
- per-container memory usage
- network throughput across platform containers

### 6. Query the curated `dbt` model

After the Airflow DAG completes, inspect the curated model:

```powershell
docker exec -it bdp-clickhouse clickhouse-client --query "SELECT * FROM analytics.device_health_summary ORDER BY metric_hour DESC, device_id LIMIT 20"
```

## Key files

- [docker-compose.yml](/C:/Users/User/OneDrive/Desktop/big-data-platform/docker-compose.yml): local platform definition
- [airflow/dags/streaming_demo.py](/C:/Users/User/OneDrive/Desktop/big-data-platform/airflow/dags/streaming_demo.py): orchestration entrypoint
- [spark/jobs/stream_to_clickhouse.py](/C:/Users/User/OneDrive/Desktop/big-data-platform/spark/jobs/stream_to_clickhouse.py): sample Spark streaming job
- [dbt/dbt_project.yml](/C:/Users/User/OneDrive/Desktop/big-data-platform/dbt/dbt_project.yml): dbt project configuration
- [dbt/models/marts/device_health_summary.sql](/C:/Users/User/OneDrive/Desktop/big-data-platform/dbt/models/marts/device_health_summary.sql): curated analytics model
- [data-generator/producer.py](/C:/Users/User/OneDrive/Desktop/big-data-platform/data-generator/producer.py): synthetic event source
- [clickhouse/init/01_create_tables.sql](/C:/Users/User/OneDrive/Desktop/big-data-platform/clickhouse/init/01_create_tables.sql): warehouse schema bootstrap
- [config/grafana/provisioning/dashboards/platform-overview.json](/C:/Users/User/OneDrive/Desktop/big-data-platform/config/grafana/provisioning/dashboards/platform-overview.json): provisioned monitoring dashboard

## Current scope

This first implementation focuses on a strong local developer platform rather than every tool from the architecture image. The stack currently includes the core path:

- source simulation
- Kafka ingestion
- Spark processing
- Airflow orchestration
- output quality validation
- ClickHouse analytics
- dbt transformations
- MinIO lake storage
- Grafana and Prometheus monitoring

The following components from the broader target architecture are not wired in yet:

- RabbitMQ
- Apache Pulsar
- Feast
- MLflow
- Apache Atlas
- Great Expectations
- Apache Rewuk
- Keycloak
- Vault
- Kubernetes
- GitLab CI/CD
- Terraform

## Good next steps

- Persist curated parquet datasets into MinIO
- Add Great Expectations or Soda checks for richer data validation
- Add exporter-based dashboards for Kafka, Spark, Airflow, and ClickHouse internals
- Add a second Kafka consumer for a serving or feature-store use case
- Add CI for linting and Compose validation
