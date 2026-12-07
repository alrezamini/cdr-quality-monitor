"""Smoke test job for the infrastructure.

This job does a check of the connection from Spark to HDFS.
It writes a small table to HDFS and reads it again.
The Spark colleague puts the real jobs in this folder.
"""
import os
import sys

from pyspark.sql import SparkSession


def main() -> int:
    hdfs_url = os.environ.get("HDFS_URL", "hdfs://namenode:8020")
    curated_dir = os.environ.get("HDFS_CURATED_DIR", "/data/curated")
    target = f"{hdfs_url}{curated_dir}/_smoke_test"

    spark = SparkSession.builder.appName("infra-smoke-test").getOrCreate()

    rows = [("CELL0001", 1), ("CELL0002", 2), ("CELL0003", 3)]
    spark.createDataFrame(rows, ["cell_id", "value"]).write.mode("overwrite").parquet(target)

    count = spark.read.parquet(target).count()
    spark.stop()

    if count != len(rows):
        print(f"SMOKE TEST FAILED: expected {len(rows)} rows, found {count}.")
        return 1

    print(f"SMOKE TEST OK: wrote and read {count} rows at {target}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
