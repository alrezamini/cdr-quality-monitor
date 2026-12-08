# تصویر Spark دمو با JARهای Kafka و ClickHouse بر اساس Spark 4.2.1 / Scala 2.13.
FROM spark:4.2.1-scala2.13-java17-python3-ubuntu

USER root
RUN mkdir -p /demo-state && chown 185:0 /demo-state
ADD --chmod=644 https://repo.maven.apache.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.13/4.2.1/spark-sql-kafka-0-10_2.13-4.2.1.jar /opt/spark/jars/
ADD --chmod=644 https://repo.maven.apache.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.2.1/spark-token-provider-kafka-0-10_2.13-4.2.1.jar /opt/spark/jars/
ADD --chmod=644 https://repo.maven.apache.org/maven2/org/apache/kafka/kafka-clients/3.9.2/kafka-clients-3.9.2.jar /opt/spark/jars/
ADD --chmod=644 https://repo.maven.apache.org/maven2/org/apache/commons/commons-pool2/2.13.1/commons-pool2-2.13.1.jar /opt/spark/jars/
ADD --chmod=644 --checksum=sha256:21ea6bffa0d53ebd3b0268111bd62288378dd8b7359ed3234229055bf0026dc2 https://repo.maven.apache.org/maven2/com/clickhouse/spark/clickhouse-spark-runtime-4.2_2.13/0.11.0/clickhouse-spark-runtime-4.2_2.13-0.11.0.jar /opt/spark/jars/

COPY ingest-of-kafka/kafka_ingest /app/kafka_ingest
COPY spark-pipeline/spark_cdr /app/spark_cdr
COPY spark-pipeline/jobs/stream.py /app/job.py
COPY spark-pipeline/spark-ui/spark-ui.conf /app/spark-ui.conf
COPY output-sink/clickhouse_sink /app/clickhouse_sink

ENV PYTHONPATH=/app PYTHONDONTWRITEBYTECODE=1 CDR_DATA_DIR=/input \
    CDR_OUTPUT_DIR=/demo-state/output CDR_CHECKPOINT_DIR=/demo-state/checkpoints \
    CDR_STREAM_MODE=continuous
USER 185
ENTRYPOINT ["/opt/spark/bin/spark-submit"]
CMD ["--master", "local[2]", "--driver-memory", "768m", "--properties-file", "/app/spark-ui.conf", "--conf", "spark.sql.session.timeZone=UTC", "--conf", "spark.sql.shuffle.partitions=4", "/app/job.py"]
