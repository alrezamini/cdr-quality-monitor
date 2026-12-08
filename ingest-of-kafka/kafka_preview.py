# چند پیام از تاپیک انتخابی را با Spark می‌خواند و ستون‌های قابل بررسی را چاپ می‌کند.
"""پیش‌نمایش پیام‌های Kafka با یک خواندن محدود Spark."""

import json
import os

from pyspark.sql import SparkSession, functions as F


# به Kafka وصل می‌شود و پنج آفست اول پارتیشن صفر را در ترمینال نشان می‌دهد.
def main() -> None:
    """پنج پیام ابتدای پارتیشن صفر را از تاپیک پروفایل انتخاب‌شده نشان می‌دهد."""
    topic = os.environ["KAFKA_TOPIC"]
    servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    spark = SparkSession.builder.appName(f"Spark CDR Kafka preview: {topic}").getOrCreate()
    try:
        spark.sparkContext.setLogLevel("WARN")
        # خواندن از نخستین آفست موجود باعث می‌شود پیش‌نمایش با retention هم کار کند.
        messages = (
            spark.read.format("kafka")
            .option("kafka.bootstrap.servers", servers)
            .option("kafka.isolation.level", "read_committed")
            .option("kafka.allow.auto.create.topics", "false")
            .option("assign", json.dumps({topic: [0]}))
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load()
            .limit(5)
        )

        # مقدار پیام JSON است. شناسهٔ مشترک را در پیش‌نمایش چاپ نمی‌کنیم.
        preview = messages.select(
            "partition",
            "offset",
            F.col("key").cast("string").alias("kafka_key"),
            F.from_json(
                F.col("value").cast("string"),
                "event_id STRING, cell_id STRING, end_ts STRING, outcome STRING, schema_version INT",
            ).alias("cdr"),
        ).select("partition", "offset", "kafka_key", "cdr.*")
        print(f"Spark {spark.version} | Kafka {servers} | Topic {topic} | First five messages on partition 0")
        preview.orderBy("offset").show(truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
