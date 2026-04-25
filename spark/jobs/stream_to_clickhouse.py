from __future__ import annotations

import argparse
import os

import clickhouse_connect
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    count,
    dayofmonth,
    from_json,
    hour,
    max as spark_max,
    min as spark_min,
    month,
    to_timestamp,
    window,
    year,
)
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
)


KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"
)
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "events.raw")
CLICKHOUSE_HOST = os.getenv("CLICKHOUSE_HOST", "clickhouse")
CLICKHOUSE_PORT = int(os.getenv("CLICKHOUSE_PORT", "8123"))
CLICKHOUSE_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "clickhouse")
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin123")
MINIO_RAW_PATH = "s3a://datalake/raw/events"
MINIO_CURATED_PATH = "s3a://datalake/curated/device_metrics"

_S3A_FS = "org.apache.hadoop.fs.s3a.S3AFileSystem"
_S3A_CREDS = (
    "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
)


_SPARK_PACKAGES = ",".join([
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
    "org.apache.hadoop:hadoop-aws:3.3.4",
    "com.amazonaws:aws-java-sdk-bundle:1.12.262",
])


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("stream-to-clickhouse")
        .master(os.getenv("SPARK_MASTER_URL", "local[2]"))
        .config("spark.jars.packages", _SPARK_PACKAGES)
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", _S3A_FS)
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            _S3A_CREDS,
        )
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )


def source_schema() -> StructType:
    return StructType([
        StructField("event_id",   StringType(), False),
        StructField("device_id",  StringType(), False),
        StructField("event_type", StringType(), False),
        StructField("event_time", StringType(), False),
        StructField("reading",    DoubleType(), False),
        StructField("location",   StringType(), False),
    ])


def _clickhouse_client():
    return clickhouse_connect.get_client(
        host=CLICKHOUSE_HOST,
        port=CLICKHOUSE_PORT,
        password=CLICKHOUSE_PASSWORD,
    )


def _write_raw_to_minio(parsed: DataFrame, batch_id: int) -> None:
    """Persist raw events as parquet partitioned by date and hour."""
    (
        parsed
        .withColumn("year",  year("event_time"))
        .withColumn("month", month("event_time"))
        .withColumn("day",   dayofmonth("event_time"))
        .withColumn("hour",  hour("event_time"))
        .write
        .mode("append")
        .partitionBy("year", "month", "day", "hour")
        .parquet(MINIO_RAW_PATH)
    )


def _write_aggregates_to_clickhouse(aggregated: DataFrame) -> None:
    rows = aggregated.toPandas()
    if rows.empty:
        return
    client = _clickhouse_client()
    client.insert_df("analytics.device_metrics", rows)
    client.close()


def _write_aggregates_to_minio(aggregated: DataFrame) -> None:
    """Mirror aggregates to the curated zone as parquet for ad-hoc queries."""
    (
        aggregated
        .write
        .mode("append")
        .parquet(MINIO_CURATED_PATH)
    )


def process_batch(batch_df: DataFrame, batch_id: int) -> None:
    """Parse one micro-batch, land raw parquet, aggregate to ClickHouse."""
    schema = source_schema()
    parsed = (
        batch_df
        .selectExpr("CAST(value AS STRING) AS payload")
        .select(from_json(col("payload"), schema).alias("e"))
        .select("e.*")
        .withColumn("event_time", to_timestamp("event_time"))
    )

    if parsed.rdd.isEmpty():
        return

    # 1. Land raw events in the data lake
    _write_raw_to_minio(parsed, batch_id)

    # 2. Aggregate by device, event_type, location — 1-minute windows
    aggregated = (
        parsed
        .groupBy(
            window(col("event_time"), "1 minute"),
            col("device_id"),
            col("event_type"),
            col("location"),
        )
        .agg(
            count("*").alias("events"),
            avg("reading").alias("avg_reading"),
            spark_min("reading").alias("min_reading"),
            spark_max("reading").alias("max_reading"),
        )
        .select(
            col("window.start").alias("window_start"),
            col("device_id"),
            col("event_type"),
            col("location"),
            col("events"),
            col("avg_reading"),
            col("min_reading"),
            col("max_reading"),
        )
    )

    # 3. Write aggregates to ClickHouse and mirror to curated parquet
    _write_aggregates_to_clickhouse(aggregated)
    _write_aggregates_to_minio(aggregated)


def main(trigger_once: bool) -> None:
    spark = create_spark_session()

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )

    query_builder = (
        raw_stream.writeStream
        .outputMode("append")
        .foreachBatch(process_batch)
        .option(
            "checkpointLocation",
            os.getenv(
                "SPARK_CHECKPOINT_DIR",
                "/opt/airflow/jobs/.checkpoint/stream_to_clickhouse",
            ),
        )
    )

    if trigger_once:
        query = query_builder.trigger(once=True).start()
    else:
        query = query_builder.start()
    query.awaitTermination()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--trigger-once", action="store_true")
    args = parser.parse_args()
    main(trigger_once=args.trigger_once)
