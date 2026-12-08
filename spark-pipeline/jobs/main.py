# شمارش اولیهٔ تماس‌های مجموعه را به تفکیک سلول و دقیقه نشان می‌دهد.
"""شمارش آفلاین رکوردهای تماس به تفکیک سلول و دقیقه در Spark."""

import os
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import StringType, StructField, StructType, TimestampType


# فایل تماس را می‌خواند و رکوردهای هر سلول و دقیقه را می‌شمارد.
def count_calls(spark: SparkSession, input_path: Path) -> DataFrame:
    """رکوردهای تماس را بر اساس شناسهٔ سلول و دقیقهٔ پایان گروه‌بندی می‌کند.

    Args:
        spark: نشست Spark با منطقهٔ زمانی UTC.
        input_path: مسیر فایل JSON Lines تماس‌ها، فشرده یا عادی.

    Returns:
        جدول Spark شامل cell_id، end_minute_utc و call_count.
    """
    schema = StructType([
        StructField("cell_id", StringType()),
        StructField("end_ts", TimestampType()),
    ])
    calls = spark.read.schema(schema).json(str(input_path))
    return (
        calls.withColumn("end_minute_utc", F.date_trunc("minute", "end_ts"))
        .groupBy("cell_id", "end_minute_utc")
        .agg(F.count("*").alias("call_count"))
    )


# نشست Spark محلی را راه می‌اندازد و نتیجهٔ شمارش و جمع کل را چاپ می‌کند.
def main() -> None:
    """فایل مجموعه را پردازش می‌کند و ده سطر اول و جمع کل را نشان می‌دهد."""
    dataset = os.environ["CDR_PROFILE"]
    input_path = Path(os.environ["CDR_DATA_DIR"]) / "cdr.jsonl.gz"
    spark = (
        SparkSession.builder.appName(f"Spark CDR {dataset}")
        .master(os.environ["SPARK_MASTER"])
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    try:
        counts = count_calls(spark, input_path)
        print(f"Spark {spark.version} | Dataset: {dataset} | Input: {input_path.name} | Time zone: UTC")
        counts.orderBy("cell_id", "end_minute_utc").show(10, truncate=False)

        totals = counts.agg(
            F.count("*").alias("cell_minutes"),
            F.sum("call_count").alias("total_calls"),
        ).first()
        print(f"Cell-minute groups: {totals.cell_minutes} | Total calls: {totals.total_calls}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
