FROM apache/airflow:2.9.1-python3.11

USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-17-jdk-headless \
    && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

USER airflow
RUN pip install --no-cache-dir \
    clickhouse-connect==0.7.8 \
    dbt-clickhouse==1.7.2 \
    kafka-python==2.0.2 \
    pyspark==3.5.1 \
    requests==2.31.0
