from __future__ import annotations

from datetime import datetime

import clickhouse_connect
import requests
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from kafka import KafkaConsumer


def validate_dependencies() -> None:
    consumer = KafkaConsumer(
        bootstrap_servers="kafka:29092",
        group_id="airflow-smoke-check",
        auto_offset_reset="latest",
        consumer_timeout_ms=1000,
    )
    consumer.topics()
    consumer.close()

    client = clickhouse_connect.get_client(
        host="clickhouse", port=8123, password="clickhouse"
    )
    client.command("SELECT 1")
    client.close()

    response = requests.get(
        "http://minio:9000/minio/health/live", timeout=5
    )
    response.raise_for_status()


def validate_aggregates() -> None:
    client = clickhouse_connect.get_client(
        host="clickhouse", port=8123, password="clickhouse"
    )
    result = client.query(
        """
        SELECT
            count()          AS rows_loaded,
            min(avg_reading) AS min_avg,
            max(avg_reading) AS max_avg
        FROM analytics.device_metrics
        WHERE window_start >= now() - INTERVAL 2 HOUR
        """
    )
    client.close()

    rows_loaded, min_avg, max_avg = result.result_rows[0]

    if rows_loaded == 0:
        raise ValueError("No recent aggregates in ClickHouse.")
    if min_avg is None or max_avg is None:
        raise ValueError("Aggregate output is missing average readings.")
    if min_avg < -50 or max_avg > 1500:
        raise ValueError(
            f"Readings out of expected range: min={min_avg}, max={max_avg}"
        )


with DAG(
    dag_id="streaming_demo_pipeline",
    description=(
        "Validates dependencies, runs Spark, checks output quality,"
        " and builds dbt models."
    ),
    start_date=datetime(2024, 1, 1),
    schedule="@hourly",
    catchup=False,
    tags=["demo", "streaming", "dbt"],
) as dag:
    healthcheck = PythonOperator(
        task_id="validate_kafka_clickhouse_minio",
        python_callable=validate_dependencies,
    )

    spark_job = BashOperator(
        task_id="run_spark_stream_once",
        bash_command=(
            "python /opt/airflow/jobs/stream_to_clickhouse.py"
            " --trigger-once"
        ),
    )

    quality_check = PythonOperator(
        task_id="validate_recent_clickhouse_aggregates",
        python_callable=validate_aggregates,
    )

    dbt_build = BashOperator(
        task_id="build_dbt_models",
        bash_command=(
            "cd /opt/airflow/dbt &&"
            " dbt build --profiles-dir /opt/airflow/dbt"
        ),
    )

    healthcheck >> spark_job >> quality_check >> dbt_build
