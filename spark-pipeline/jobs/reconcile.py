# مسیر جریانی Kafka را روی snapshot مجموعه اجرا و با Batch تطبیق می‌دهد.
"""تطبیق Streaming و Batch مستقل و ثبت پنجره‌های نیازمند اصلاح."""

import json
import time
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.streaming import StreamingQuery

from clickhouse_sink.writer import append_rows, configure_clickhouse
from kafka_ingest.reader import kafka_reader, snapshot_offsets

from spark_cdr.batch import batch_metrics
from spark_cdr.config import Settings, load_settings
from spark_cdr.progress import SnapshotProgress
from spark_cdr.sources import read_raw_calls, read_references
from spark_cdr.streaming import start_queries


# منتظر پایان snapshot می‌ماند و تعداد پیام‌ها و آفست پایانی را کنترل می‌کند.
def check_stream(query: StreamingQuery, ending: dict, settings: Settings,
                 listener: SnapshotProgress) -> tuple[list, int]:
    """تأیید می‌کند خواندن جریانی دقیقاً در محدودهٔ توافق‌شده تمام شده است.

    Args:
        query: اجرای AvailableNow.
        ending: آفست پایانی snapshot قبل از اجرا.
        settings: تعداد پیام مورد انتظار و مهلت اجرای snapshot.
        listener: گزارش کامل micro-batchها تا پایان Query.

    Returns:
        Spark progress list and the number of Kafka rows read.
    """
    if not query.awaitTermination(settings.snapshot_timeout):
        raise TimeoutError(f"Kafka snapshot did not finish in {settings.snapshot_timeout} seconds.")
    progress = [batch for batch in listener.completed(query) if batch["sources"]]
    ends = [batch["sources"][0]["endOffset"] for batch in progress if batch["sources"][0]["endOffset"]]
    raw_end = ends[-1] if ends else None
    actual_end = json.loads(raw_end) if isinstance(raw_end, str) else raw_end
    actual_calls = sum(batch["numInputRows"] for batch in progress)
    # The producer is at-least-once, so Kafka may hold extra copies. Spark drops them.
    if actual_end != ending or actual_calls < settings.expected_calls:
        raise ValueError(f"Kafka {settings.dataset} snapshot changed or has too few rows: "
                         f"ending={actual_end}; expected at least {settings.expected_calls}, observed={actual_calls}.")
    return progress, actual_calls


# همان محدودهٔ پیام را در Batch می‌خواند و برابری آن را با فایل اصلی می‌سنجد.
def reference_metrics(spark: SparkSession, settings: Settings, inventory: DataFrame,
                      telemetry: DataFrame, output_schema) -> tuple[DataFrame, dict]:
    """فایل مرجع و پیام‌های Kafka را مقایسه و خروجی کامل Batch را می‌سازد.

    Args:
        spark: نشست Spark با UTC.
        settings: تنظیمات دارای آفست دقیق شروع و پایان.
        inventory: مرجع یکتای سلول.
        telemetry: مرجع یکتای تله‌متری.
        output_schema: انواع خروجیِ ثبت‌شدهٔ Streaming.

    Returns:
        Reference metrics with the stream output columns, and Kafka input checks.

    Raises:
        ValueError: If a record of the input file is missing from the Kafka snapshot.
    """
    # The reference comes from the Kafka snapshot, so Kafka-only late records are counted.
    kafka = (
        read_raw_calls(spark, settings)
        .withColumn("raw", F.regexp_replace("raw", r"[\r\n]+$", ""))
        .persist(StorageLevel.DISK_ONLY)
    )
    try:
        records = kafka.select("raw").distinct()
        # The input file is only a sanity check: all its records must be in Kafka.
        local = read_raw_calls(spark, replace(settings, source="file")).select("raw")
        if local.count() != settings.expected_calls:
            raise ValueError(f"The {settings.dataset} file does not have {settings.expected_calls} records.")
        missing = local.subtract(records).count()
        if missing:
            raise ValueError(f"{missing} records of the {settings.dataset} file are missing from the Kafka snapshot.")
        kafka_rows = kafka.count()
        checks = {
            "kafka_rows": kafka_rows,
            "exact_duplicate_rows": kafka_rows - records.count(),
            "kafka_only_records": records.subtract(local).count(),
        }
        # batch_metrics keeps the first valid copy of each event_id in Kafka order.
        reference = batch_metrics(kafka, inventory, telemetry).select(
            *[F.col(field.name).cast(field.dataType).alias(field.name) for field in output_schema]
        ).persist(StorageLevel.MEMORY_AND_DISK)
        reference.count()
        return reference, checks
    finally:
        kafka.unpersist()


# اختلاف‌های Streaming را طبقه‌بندی و ترتیب تحویل کامل DEV را ثبت می‌کند.
def reconcile_outputs(spark: SparkSession, settings: Settings, inventory: DataFrame, telemetry: DataFrame,
                      watermark: str) -> dict:
    """ردیف‌های تأییدشده و پنجره‌های نیازمند تکمیل را در خروجی کامل ترکیب می‌کند.

    Args:
        spark: نشست Spark با UTC.
        settings: تنظیمات اجرا و مسیر خروجی.
        inventory: مرجع سلول.
        telemetry: مرجع تله‌متری.
        watermark: Watermark گزارش‌شده در آخرین batch.

    Returns:
        تعداد پنجره‌های نهایی، باز و اصلاح‌شده به همراه جمع آمار تحویل.
    """
    observed = spark.read.parquet(str(settings.output_dir / "metrics")).persist(StorageLevel.MEMORY_AND_DISK)
    reference, checks = reference_metrics(spark, settings, inventory, telemetry, observed.schema)
    try:
        verified = observed.intersectAll(reference)
        differences = reference.exceptAll(verified)
        counts = differences.agg(
            F.count_if(F.col("window_start") + F.expr("INTERVAL 1 MINUTE")
                       > F.lit(watermark).cast("timestamp")).alias("open_windows"),
            F.count_if(F.col("window_start") + F.expr("INTERVAL 1 MINUTE")
                       <= F.lit(watermark).cast("timestamp")).alias("closed_corrected"),
        ).first()
        # خروجی منطبقِ Stream حفظ می‌شود و نسخهٔ مرجع برای پنجره‌های باز یا متفاوت اضافه می‌شود.
        result = verified.unionByName(differences).persist(StorageLevel.MEMORY_AND_DISK)
        try:
            stats = result.agg(
                F.count("*").alias("windows"),
                F.sum(F.col("completed_calls") + F.col("dropped_calls") + F.col("failed_calls")).alias("calls"),
            ).first()
            expected = reference.agg(F.count("*").alias("windows"), F.sum(
                F.col("completed_calls") + F.col("dropped_calls") + F.col("failed_calls")
            ).alias("calls")).first()
            if stats != expected:
                raise ValueError("Reconciled output did not match the reference.")
            result.write.option("compression", "snappy").parquet(str(settings.output_dir / "reconciled"))
            return {
                "stream_rows": observed.count(),
                "matched_stream_rows": verified.count(),
                "open_windows_filled": counts.open_windows,
                "closed_windows_corrected": counts.closed_corrected,
                "reconciled_rows": stats.windows,
                "reconciled_calls": stats.calls,
                **checks,
            }
        finally:
            result.unpersist()
    finally:
        reference.unpersist()
        observed.unpersist()


# هر دو شاخهٔ Streaming را اجرا و تحویل کامل همان snapshot را ثبت می‌کند.
def main() -> None:
    """Kafka را فقط می‌خواند و آمار کامل مجموعه را پس از تطبیق صادر می‌کند."""
    settings = load_settings()
    if settings.source != "kafka" or settings.output_dir.exists():
        raise ValueError("Kafka settings and a new output directory are required.")
    start = snapshot_offsets("CDR_KAFKA_START", settings.kafka_topic)
    end = snapshot_offsets("CDR_KAFKA_END", settings.kafka_topic)
    if set(start[settings.kafka_topic]) != set(end[settings.kafka_topic]):
        raise ValueError("Kafka partitions changed during snapshot capture.")
    snapshot = replace(settings, starting_offsets=json.dumps(start), ending_offsets=json.dumps(end))
    spark = SparkSession.builder.appName(f"Spark CDR {settings.dataset} reconciliation").getOrCreate()
    listener = SnapshotProgress()
    spark.streams.addListener(listener)
    try:
        spark.sparkContext.setLogLevel("WARN")
        # Check the ClickHouse table before the long snapshot run.
        options, write_partitions = configure_clickhouse(spark)
        inventory, telemetry = read_references(spark, snapshot)
        raw = (
            kafka_reader(spark.readStream, snapshot).option("maxOffsetsPerTrigger", snapshot.max_offsets).load()
            .selectExpr("partition", "offset", "CAST(value AS STRING) AS raw")
        )
        with TemporaryDirectory(prefix="cdr-kafka-dev-") as directory:
            queries = start_queries(
                raw, Path(directory), snapshot.output_dir, inventory, telemetry, snapshot.watermark_delay,
                available_now=True,
            )
            try:
                progress, kafka_rows = check_stream(queries[0], end, snapshot, listener)
                check_stream(queries[1], end, snapshot, listener)
            finally:
                for query in queries:
                    if query.isActive:
                        query.stop()
        watermarks = [batch["eventTime"]["watermark"] for batch in progress if "watermark" in batch["eventTime"]]
        stats = reconcile_outputs(spark, snapshot, inventory, telemetry, watermarks[-1])
        # Epoch milliseconds: always above stream rows (1) and earlier reconcile runs.
        version = time.time_ns() // 1_000_000
        reconciled = spark.read.parquet(str(snapshot.output_dir / "reconciled"))
        append_rows(reconciled, options, write_partitions, source="batch", version=version)
        quarantine = snapshot.output_dir / "quarantine"
        rejected = spark.read.parquet(str(quarantine)).count() if any(quarantine.glob("*.parquet")) else 0
        summary = {
            "dataset": snapshot.dataset,
            "topic": snapshot.kafka_topic,
            "starting_offsets": start,
            "ending_offsets": end,
            "watermark_delay": snapshot.watermark_delay,
            "last_watermark_utc": watermarks[-1],
            "input_calls": snapshot.expected_calls,
            # Kafka rows above the file count: producer duplicates or injected records.
            "extra_kafka_rows": kafka_rows - snapshot.expected_calls,
            "clickhouse_table": f"{options['database']}.{options['table']}",
            "clickhouse_version": version,
            "data_micro_batches": sum(batch["numInputRows"] > 0 for batch in progress),
            "quarantine_rows": rejected,
            **stats,
        }
        (snapshot.output_dir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
        print(f"Kafka {snapshot.dataset.upper()} Streaming | Input: {summary['input_calls']} | Finalized: {stats['stream_rows']} | "
              f"Matched: {stats['matched_stream_rows']} | Quarantine: {rejected}")
        print(f"Batch reconciliation | Open filled: {stats['open_windows_filled']} | "
              f"Closed corrected: {stats['closed_windows_corrected']} | "
              f"Final rows: {stats['reconciled_rows']} | Calls: {stats['reconciled_calls']}")
        print(f"VERIFIED: all {snapshot.dataset} file records are in the Kafka snapshot | "
              f"Exact duplicates: {stats['exact_duplicate_rows']} | Kafka-only: {stats['kafka_only_records']}")
        print(f"ClickHouse | Table: {summary['clickhouse_table']} | Rows: {stats['reconciled_rows']} | "
              f"source=batch | version={version}")
    finally:
        spark.streams.removeListener(listener)
        spark.stop()


if __name__ == "__main__":
    main()
