FROM spark:3.5.8-scala2.12-java17-python3-ubuntu

USER root

# hadoop-aws + matching aws-java-sdk-bundle give Spark S3A support for MinIO.
# Versions are pinned to match the Hadoop 3.3.4 bundled with Spark 3.5.x.
RUN curl -fsSL \
      https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
      -o /opt/spark/jars/hadoop-aws-3.3.4.jar && \
    curl -fsSL \
      https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
      -o /opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar

RUN python3 -m pip install --no-cache-dir \
      clickhouse-connect==0.7.8 \
      pandas==2.2.2 \
      requests==2.31.0
