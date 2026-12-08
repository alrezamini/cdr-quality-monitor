# استریم پروفایل انتخاب‌شده را از Kafka تا جدول موجود ClickHouse اجرا می‌کند.
"""مصرف جریانی Kafka، ثبت آمار نهایی در ClickHouse و نگهداری ردها در Quarantine."""

import json
import os
from functools import partial
from pathlib import Path

from pyspark.sql import SparkSession

from clickhouse_sink.writer import configure_clickhouse, write_metrics
from kafka_ingest.reader import kafka_reader

from spark_cdr.config import load_settings
from spark_cdr.progress import SnapshotProgress
from spark_cdr.quality import validate_records
from spark_cdr.sources import read_references
from spark_cdr.streaming import finalized_metrics, quarantine_records


# آمار و ردها را با Checkpoint مستقل و یک Trigger مشترک اجرا می‌کند.
def main() -> None:
    """مسیر مستقیم ClickHouse را پیوسته یا در حالت snapshot اجرا می‌کند."""
    settings = load_settings()
    if settings.source != "kafka":
        raise ValueError("The direct ClickHouse stream requires Kafka.")
    checkpoint = Path(os.environ["CDR_CHECKPOINT_DIR"])
    available_now = os.environ.get("CDR_STREAM_MODE") == "snapshot"
    trigger = {"availableNow": True} if available_now else {"processingTime": settings.trigger_interval}
    spark = SparkSession.builder.appName(f"Spark CDR {settings.dataset} Kafka to ClickHouse").getOrCreate()
    progress = SnapshotProgress() if available_now else None
    if progress is not None:
        spark.streams.addListener(progress)
    queries = []
    try:
        spark.sparkContext.setLogLevel("WARN")
        options, write_partitions = configure_clickhouse(spark)
        inventory, telemetry = read_references(spark, settings)
        raw = (kafka_reader(spark.readStream, settings).option("maxOffsetsPerTrigger", settings.max_offsets).load()
               .selectExpr("partition", "offset", "CAST(value AS STRING) AS raw"))
        records = validate_records(raw, inventory)
        metrics = (finalized_metrics(records, inventory, telemetry, settings.watermark_delay)
                   .writeStream.queryName("cdr_clickhouse_metrics").outputMode("append").trigger(**trigger)
                   .option("checkpointLocation", str(checkpoint / "metrics"))
                   .foreachBatch(partial(write_metrics, options=options, write_partitions=write_partitions)).start())
        queries.append(metrics)
        quarantine = (quarantine_records(records).writeStream.queryName("cdr_quarantine")
                      .outputMode("append").trigger(**trigger).format("parquet")
                      .option("checkpointLocation", str(checkpoint / "quarantine"))
                      .start(str(settings.output_dir / "quarantine")))
        queries.append(quarantine)
        if progress is not None:
            for query in queries:
                if not query.awaitTermination(settings.snapshot_timeout):
                    raise TimeoutError(f"{query.name} exceeded {settings.snapshot_timeout} seconds.")
            summary = {
                "dataset": settings.dataset,
                "topic": settings.kafka_topic,
                "watermark_delay": settings.watermark_delay,
                "metrics": progress.completed(metrics),
                "quarantine": progress.completed(quarantine),
            }
            (settings.output_dir / "progress.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
            for name in ("metrics", "quarantine"):
                print(f"{name}: {sum(step['numInputRows'] for step in summary[name])} Kafka input rows", flush=True)
        else:
            spark.streams.awaitAnyTermination()
    finally:
        for query in queries:
            if query.isActive:
                query.stop()
        if progress is not None:
            spark.streams.removeListener(progress)
        spark.stop()


if __name__ == "__main__":
    main()
