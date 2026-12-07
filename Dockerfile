FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root
WORKDIR /opt/lab

COPY jobs/ /opt/lab-jobs/
RUN mkdir -p /opt/lab-docs

ENTRYPOINT ["/bin/bash", "-c"]
CMD ["/opt/spark/bin/spark-submit --master ${SPARK_MASTER_URL} /opt/lab-jobs/task7_hdfs_parquet_lab.py && /opt/spark/bin/spark-submit --master ${SPARK_MASTER_URL} /opt/lab-jobs/task8_perf_benchmark.py"]
