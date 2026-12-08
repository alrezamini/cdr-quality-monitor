# مسیر جریانی Kafka را روی snapshot مجموعه اجرا و با Batch تطبیق می‌دهد.
"""تطبیق Streaming و Batch مستقل و ثبت پنجره‌های نیازمند اصلاح."""

import json
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.streaming import StreamingQuery

from kafka_ingest.reader import kafka_reader, snapshot_offsets

from spark_cdr.batch import batch_metrics
from spark_cdr.config import Settings, load_settings
from spark_cdr.progress import SnapshotProgress
from spark_cdr.sources import read_raw_calls, read_references
from spark_cdr.streaming import start_queries


# منتظر پایان snapshot می‌ماند و تعداد پیام‌ها و آفست پایانی را کنترل می‌کند.
def check_stream(query: StreamingQuery, ending: dict, settings: Settings, listener: SnapshotProgress) -> list:
    """تأیید می‌کند خواندن جریانی دقیقاً در محدودهٔ توافق‌شده تمام شده است.

    Args:
        query: اجرای AvailableNow.
        ending: آفست پایانی snapshot قبل از اجرا.
        settings: تعداد پیام مورد انتظار و مهلت اجرای snapshot.
        listener: گزارش کامل micro-batchها تا پایان Query.

    Returns:
        فهرست progressهای واقعی Spark برای گزارش Watermark و تعداد batch.
    """
    if not query.awaitTermination(settings.snapshot_timeout):
        raise TimeoutError(f"Kafka snapshot did not finish in {settings.snapshot_timeout} seconds.")
    progress = [batch for batch in listener.completed(query) if batch["sources"]]
    ends = [batch["sources"][0]["endOffset"] for batch in progress if batch["sources"][0]["endOffset"]]
    raw_end = ends[-1] if ends else None
    actual_end = json.loads(raw_end) if isinstance(raw_end, str) else raw_end
    actual_calls = sum(batch["numInputRows"] for batch in progress)
    if actual_end != ending or actual_calls != settings.expected_calls:
        raise ValueError(f"Kafka {settings.dataset} snapshot changed or record count differed: "
                         f"ending={actual_end}; expected rows={settings.expected_calls}, observed={actual_calls}.")
    return progress


# همان محدودهٔ پیام را در Batch می‌خواند و برابری آن را با فایل اصلی می‌سنجد.
def reference_metrics(spark: SparkSession, settings: Settings, inventory: DataFrame,
                      telemetry: DataFrame, output_schema) -> DataFrame:
    """فایل مرجع و پیام‌های Kafka را مقایسه و خروجی کامل Batch را می‌سازد.

    Args:
        spark: نشست Spark با UTC.
        settings: تنظیمات دارای آفست دقیق شروع و پایان.
        inventory: مرجع یکتای سلول.
        telemetry: مرجع یکتای تله‌متری.
        output_schema: انواع خروجیِ ثبت‌شدهٔ Streaming.

    Returns:
        آمار مرجع با ترتیب و نوع ستون‌های خروجی جریانی.
    """
    batch = (
        kafka_reader(spark.read, settings).option("endingOffsets", settings.ending_offsets).load()
        .select(F.regexp_replace(F.col("value").cast("string"), r"[\r\n]+$", "").alias("record"))
        .persist(StorageLevel.DISK_ONLY)
    )
    try:
        local = read_raw_calls(spark, replace(settings, source="file"))
        local_payload = local.select(F.col("raw").alias("record"))
        if (
            batch.count() != settings.expected_calls or local_payload.count() != settings.expected_calls
            or batch.exceptAll(local_payload).limit(1).count()
        ):
            raise ValueError(f"Kafka snapshot does not match the supplied {settings.dataset} file.")
        reference = batch_metrics(local, inventory, telemetry).select(
            *[F.col(field.name).cast(field.dataType).alias(field.name) for field in output_schema]
        ).persist(StorageLevel.MEMORY_AND_DISK)
        reference.count()
        return reference
    finally:
        batch.unpersist()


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
    reference = reference_metrics(spark, settings, inventory, telemetry, observed.schema)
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
                progress = check_stream(queries[0], end, snapshot, listener)
                check_stream(queries[1], end, snapshot, listener)
            finally:
                for query in queries:
                    if query.isActive:
                        query.stop()
        watermarks = [batch["eventTime"]["watermark"] for batch in progress if "watermark" in batch["eventTime"]]
        stats = reconcile_outputs(spark, snapshot, inventory, telemetry, watermarks[-1])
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
        print(f"VERIFIED: committed Kafka snapshot matches the {snapshot.dataset} input file.")
    finally:
        spark.streams.removeListener(listener)
        spark.stop()


if __name__ == "__main__":
    main()
