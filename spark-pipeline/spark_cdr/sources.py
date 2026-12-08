# سه ورودی DEV را با اسکیماهای صریح می‌خواند و کلید مرجع‌ها را کنترل می‌کند.
"""خواندن CDR از فایل یا Kafka و کنترل Inventory و تله‌متری."""

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, functions as F

from kafka_ingest.reader import kafka_reader

from .config import Settings


INVENTORY_SCHEMA = "cell_id STRING, region_id STRING, technology STRING, capacity_mbps INT, active BOOLEAN"
TELEMETRY_SCHEMA = (
    "cell_id STRING, event_ts STRING, latency_ms INT, dl_mbps INT, utilization_pct INT, rsrp_dbm INT"
)


# متن خام و ترتیب قطعی هر رکورد را برای Batch بازمی‌گرداند.
def read_raw_calls(spark: SparkSession, settings: Settings) -> DataFrame:
    """یک ورودی محدود را از فایل مجموعه یا محدودهٔ آفست Kafka می‌خواند.

    Args:
        spark: نشست Spark با تنظیم زمان UTC.
        settings: منبع و محدودهٔ آفست Kafka یا مسیر ورودی مجموعه.

    Returns:
        DataFrame با متن خام و کلید ترتیب ورودی.
    """
    if settings.source == "file":
        return spark.read.text(str(settings.data_dir / "cdr.jsonl.gz")).select(
            F.col("value").alias("raw"), F.monotonically_increasing_id().alias("source_order")
        )
    raw = kafka_reader(spark.read, settings).option("endingOffsets", settings.ending_offsets).load()
    return raw.select(F.col("value").cast("string").alias("raw"),
                      F.struct("partition", "offset").alias("source_order"))


# با یک جمع‌گیری، اعتبار هر ردیف و یکتایی کلید مرجع را کنترل می‌کند.
def validate_reference(frame: DataFrame, name: str, keys: list[str], valid) -> int:
    """کلید تکراری یا مقدار نامعتبر را پیش از پیوند شناسایی می‌کند.

    Args:
        frame: جدول مرجع یا تله‌متری.
        name: نام ورودی برای پیام خطا.
        keys: ستون‌های کلید یکتا.
        valid: شرط Spark برای معتبر بودن ردیف.

    Returns:
        تعداد ردیف‌های معتبر جدول مرجع.

    Raises:
        ValueError: اگر داده نامعتبر، کلید تکراری یا جدول خالی باشد.
    """
    stats = frame.agg(
        F.count("*").alias("rows"),
        F.count_distinct(F.struct(*keys)).alias("unique_keys"),
        F.count_if(~F.coalesce(valid, F.lit(False))).alias("invalid"),
    ).first()
    if not stats.rows or stats.invalid or stats.unique_keys != stats.rows:
        raise ValueError(
            f"{name}: {stats.rows} rows, {stats.unique_keys} unique keys, {stats.invalid} invalid rows."
        )
    return stats.rows


# فهرست سلول‌ها را بارگیری و یکتایی و اعتبار آن را بررسی می‌کند.
def read_inventory(spark: SparkSession, data_dir: Path) -> DataFrame:
    """مرجع سلول‌های DEV را یک‌بار با اسکیما و قواعد صریح می‌خواند.

    Args:
        spark: نشست Spark برای خواندن CSV.
        data_dir: پوشهٔ ورودی حاوی cell_inventory.csv.

    Returns:
        DataFrame مرجع با کلید یکتای cell_id.
    """
    inventory = (spark.read.option("header", True).option("enforceSchema", False)
                 .schema(INVENTORY_SCHEMA).csv(str(data_dir / "cell_inventory.csv")))
    validate_reference(
        inventory, "inventory", ["cell_id"],
        (F.length(F.trim("cell_id")) > 0) & (F.length(F.trim("region_id")) > 0)
        & (F.length(F.trim("technology")) > 0) & F.col("active").isNotNull()
        & F.col("capacity_mbps").between(0, 65535),
    )
    return inventory


# اطلاعات سلول و نمونه‌های تله‌متری را با نوع‌های مشخص برای پیوند آماده می‌کند.
def read_references(spark: SparkSession, settings: Settings) -> tuple[DataFrame, DataFrame]:
    """Inventory و تله‌متری DEV را می‌خواند و دامنهٔ اندازه‌گیری‌ها را بررسی می‌کند.

    Args:
        spark: نشست Spark با منطقهٔ زمانی UTC.
        settings: مسیر فایل‌های مرجع DEV.

    Returns:
        زوج جدول یکتای Inventory و جدول یکتای تله‌متری بر اساس سلول و دقیقه.
    """
    reader = spark.read.option("header", True).option("enforceSchema", False)
    inventory = read_inventory(spark, settings.data_dir)
    telemetry = reader.schema(TELEMETRY_SCHEMA).csv(str(settings.data_dir / "telemetry_optional.csv.gz"))
    sampled = telemetry.withColumn("window_start", F.try_to_timestamp("event_ts"))
    validate_reference(
        sampled, "telemetry", ["cell_id", "window_start"],
        (F.length(F.trim("cell_id")) > 0)
        & (F.col("window_start") == F.date_trunc("minute", "window_start"))
        & F.col("latency_ms").between(0, 65535) & F.col("dl_mbps").between(0, 65535)
        & F.col("utilization_pct").between(0, 100) & F.col("rsrp_dbm").between(-128, 127),
    )
    return inventory, sampled.drop("event_ts").select(
        "cell_id", "window_start", "latency_ms", "dl_mbps",
        F.col("utilization_pct").cast("tinyint").alias("utilization_pct"),
        F.col("rsrp_dbm").cast("tinyint").alias("rsrp_dbm"),
    )
