# آمار نهایی سلول‌ـ‌دقیقه را با کانکتور رسمی ClickHouse می‌نویسد.
"""تنظیمات مقصد ClickHouse و نوشتن گروهی هر micro-batch."""

import os
import re
from time import perf_counter

from pyspark.sql import DataFrame, SparkSession, functions as F


# فقط تنظیمات اتصال را به کانکتور می‌دهد و نام مقصد و محدودهٔ batch را بررسی می‌کند.
def configure_clickhouse(spark: SparkSession) -> tuple[dict[str, str], int]:
    """اتصال مقصد موجود را آماده و تنظیمات نوشتن را کنترل می‌کند.

    Args:
        spark: نشست Spark با کانکتور رسمی بارگذاری‌شده.

    Returns:
        گزینه‌های اتصال و سقف پارتیشن نویسنده برای هر micro-batch.

    Raises:
        ValueError: اگر تنظیمات ناقص یا خارج از محدوده باشند.
        Exception: اگر جدول موجود نباشد یا Schema آن قابل خواندن نباشد.
    """
    protocol = os.environ.get("CLICKHOUSE_PROTOCOL", "http").strip()
    port = int(os.environ.get("CLICKHOUSE_HTTP_PORT", "8123"))
    batch_size = int(os.environ.get("CLICKHOUSE_BATCH_SIZE", "100000"))
    write_partitions = int(os.environ.get("CLICKHOUSE_WRITE_PARTITIONS", "1"))
    options = {
        "host": os.environ.get("CLICKHOUSE_HOST", "").strip(),
        "protocol": protocol,
        "http_port": str(port),
        "ssl": str(protocol == "https").lower(),
        "database": os.environ.get("CLICKHOUSE_DATABASE", "").strip(),
        "table": os.environ.get("CLICKHOUSE_TABLE", "").strip(),
        "user": os.environ.get("CLICKHOUSE_USER", "").strip(),
        "password": os.environ.get("CLICKHOUSE_PASSWORD", ""),
    }
    if not options["host"] or not options["user"] or protocol not in {"http", "https"}:
        raise ValueError("Set CLICKHOUSE_HOST, CLICKHOUSE_USER and a valid CLICKHOUSE_PROTOCOL.")
    if any(not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", options[name]) for name in ("database", "table")):
        raise ValueError("CLICKHOUSE_DATABASE and CLICKHOUSE_TABLE must name an existing table.")
    if not (1 <= port <= 65535 and 100_000 <= batch_size <= 500_000 and write_partitions >= 0):
        raise ValueError("Invalid ClickHouse port, write partitions or batch size (100000–500000).")
    spark.conf.set("spark.clickhouse.write.batchSize", batch_size)
    # خواندن Schema پیش از استریم، جدول اشتباه یا دسترسی ناکافی را آشکار می‌کند.
    spark.read.format("clickhouse").options(**options).load().schema
    return options, write_partitions


# Appends rows with their source tag and version for ReplacingMergeTree(version).
def append_rows(frame: DataFrame, options: dict[str, str], write_partitions: int, source: str, version: int) -> None:
    """Append metric rows to ClickHouse with the given source and version.

    Args:
        frame: Metric rows with the table columns except source and version.
        options: ClickHouse connection options.
        write_partitions: Max writer partitions; zero keeps the partitions.
        source: Row origin, "stream" or "batch".
        version: Row version. The highest version of a key wins after merge or FINAL.
    """
    frame = frame.withColumn("source", F.lit(source)).withColumn("version", F.lit(version).cast("long"))
    if write_partitions:
        frame = frame.coalesce(write_partitions)
    frame.write.format("clickhouse").options(**options).mode("append").save()


# هر micro-batch را با یک action کامل مصرف و مدت نوشتن آن را ثبت می‌کند.
def write_metrics(batch: DataFrame, batch_id: int, options: dict[str, str], write_partitions: int) -> None:
    """نتایج نهایی را به‌صورت Append با کانکتور رسمی ثبت می‌کند.

    Args:
        batch: ردیف‌های نهایی Spark برای این micro-batch، شامل دستهٔ خالی احتمالی.
        batch_id: شناسهٔ micro-batch در همین Checkpoint.
        options: مشخصات اتصال به جدول ClickHouse.
        write_partitions: سقف پارتیشن‌های نویسنده؛ صفر یعنی حفظ پارتیشن‌ها.
    """
    started = perf_counter()
    # Stream rows use version 1, so any later reconcile row replaces them.
    append_rows(batch, options, write_partitions, source="stream", version=1)
    print(f"CLICKHOUSE_BATCH id={batch_id} write_ms={(perf_counter() - started) * 1000:.0f}", flush=True)
