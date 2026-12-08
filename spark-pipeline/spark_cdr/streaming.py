# پردازش مشترک Streaming را برای مقصد زنده و آزمایش‌های آرشیوی آماده می‌کند.
"""ساخت آمار نهایی سلول‌ـ‌دقیقه و جداسازی خطاهای جریان CDR."""

from pathlib import Path

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.streaming import StreamingQuery

from .metrics import COUNTERS, enrich_windows, outcome_counts
from .quality import validate_records


# رویدادهای معتبر را در محدودهٔ Watermark حذف تکرار و به پنجره و خروجی تبدیل می‌کند.
def finalized_metrics(
    records: DataFrame, inventory: DataFrame, telemetry: DataFrame, delay: str
) -> DataFrame:
    """آمار نهایی سلول‌ـ‌دقیقه را از رکوردهای معتبر جریانی می‌سازد.

    Args:
        records: پیام‌ها بعد از اعتبارسنجی؛ دارای دلیل رد و Timestamp پایان.
        inventory: Inventory یکتا برای اضافه کردن مشخصات سلول.
        telemetry: نمونهٔ یکتای تله‌متری برای هر سلول و دقیقه.
        delay: مقدار آزمایشی Watermark، مانند "4 minutes".

    Returns:
        جدول جریانی قابل نوشتن در حالت Append با قرارداد خروجی DEV.
    """
    distinct_events = (
        records.where(F.size("evidence_reasons") == 0)
        .select("event_id", "cell_id", "outcome", F.col("_end").alias("end_ts"))
        .withWatermark("end_ts", delay)
        .dropDuplicatesWithinWatermark(["event_id"])
    )
    windows = distinct_events.groupBy("cell_id", F.window("end_ts", "1 minute")).agg(*outcome_counts())
    stats = windows.select("cell_id", F.col("window.start").alias("window_start"), *COUNTERS)
    for name in COUNTERS:
        value = F.col(name)
        stats = stats.withColumn(
            name, F.when(value.between(0, 65535), value.cast("int"))
            .otherwise(F.raise_error(F.lit(f"Count outside UInt16 output contract: {name}")).cast("int"))
        )
    return enrich_windows(stats, inventory, telemetry).select(
        "cell_id", "window_start", *COUNTERS, "region_id", "technology", "capacity_mbps",
        "active", "latency_ms", "dl_mbps", "utilization_pct", "rsrp_dbm",
    )


# رکوردهای مردود را با نشانی ورودی و علت خطا برای بررسی آماده می‌کند.
def quarantine_records(records: DataFrame) -> DataFrame:
    """ردیف‌های ردشده و اطلاعات لازم برای دنبال‌کردن آن‌ها را برمی‌گرداند.

    Args:
        records: پیام‌های اعتبارسنجی‌شده از Kafka یا فایل آزمایشی.

    Returns:
        جریان پیام‌های مردود با شناسه، علت و پیام خام.
    """
    location = ["line_number"] if "line_number" in records.columns else ["partition", "offset"]
    return records.where(F.size("evidence_reasons") > 0).select(
        *location, "event_id", F.col("evidence_reasons").alias("reasons"), "raw"
    )


# دو Query با مقصد و Checkpoint جدا را برای آمار و ردها راه‌اندازی می‌کند.
def start_queries(
    raw: DataFrame, checkpoint: Path, output: Path, inventory: DataFrame,
    telemetry: DataFrame, delay: str, available_now: bool = False,
) -> tuple[StreamingQuery, StreamingQuery]:
    """پیام‌های فایل یا Kafka را به دو مقصد پایدار Parquet مسیردهی می‌کند.

    Args:
        raw: DataFrame جریانی با raw و نشانی ورودی، شمارهٔ خط یا پارتیشن و آفست.
        checkpoint: پوشهٔ state و آفست‌های ذخیره‌شده برای دو Query.
        output: پوشهٔ مستقلی برای خروجی آمار و Quarantine.
        inventory: مرجع سلول‌های اعتبارسنجی‌شده.
        telemetry: مرجع تله‌متری اعتبارسنجی‌شده.
        delay: فاصلهٔ Watermark برای آزمایش.
        available_now: همهٔ دادهٔ موجود هنگام آغاز Query را پردازش و سپس متوقف می‌کند.

    Returns:
        زوج Query آمار و Query خطاها، هر کدام با Checkpoint خودش.
    """
    records = validate_records(raw, inventory)
    metrics_writer = (
        finalized_metrics(records, inventory, telemetry, delay)
        .writeStream.outputMode("append").format("parquet")
        .option("checkpointLocation", str(checkpoint / "metrics"))
    )
    quarantine_writer = (
        quarantine_records(records)
        .writeStream.outputMode("append").format("parquet")
        .option("checkpointLocation", str(checkpoint / "quarantine"))
    )
    if available_now:
        metrics_writer = metrics_writer.trigger(availableNow=True)
        quarantine_writer = quarantine_writer.trigger(availableNow=True)
    metrics = metrics_writer.start(str(output / "metrics"))
    try:
        quarantine = quarantine_writer.start(str(output / "quarantine"))
    except Exception:
        metrics.stop()
        raise
    return metrics, quarantine
