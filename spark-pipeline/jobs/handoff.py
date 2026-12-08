# خروجی مرجع را از CDR، Inventory و تله‌متری مجموعهٔ انتخاب‌شده تولید می‌کند.
"""تحویل آمار Batch و اندازه‌گیری زمان، حجم فایل و مصرف کانتینر."""

import json
from pathlib import Path
from time import perf_counter

from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F

from spark_cdr.batch import batch_metrics
from spark_cdr.config import load_settings
from spark_cdr.metrics import COUNTERS, with_report_rates
from spark_cdr.sources import read_raw_calls, read_references


# مصرف CPU و حافظهٔ کل کانتینر را از cgroup نسخهٔ یک یا دو می‌خواند.
def container_usage() -> dict:
    """اندازه‌گیری اختیاری JVM و Python را از کنترل‌گروه Linux می‌خواند.

    Returns:
        CPU تجمعی و بیشینهٔ حافظهٔ cgroup، یا دیکشنری خالی در محیط ناسازگار.
    """
    root = Path("/sys/fs/cgroup")
    try:
        stats = dict(line.split() for line in (root / "cpu.stat").read_text().splitlines())
        return {
            "cgroup_version": 2,
            "cpu_seconds": int(stats["usage_usec"]) / 1_000_000,
            "peak_memory_bytes": int((root / "memory.peak").read_text().strip()),
        }
    except (OSError, KeyError, ValueError):
        # Docker Desktop می‌تواند هنوز از فایل‌های cgroup نسخهٔ یک استفاده کند.
        try:
            return {
                "cgroup_version": 1,
                "cpu_seconds": int((root / "cpuacct/cpuacct.usage").read_text()) / 1_000_000_000,
                "peak_memory_bytes": int((root / "memory/memory.max_usage_in_bytes").read_text()),
            }
        except (OSError, ValueError):
            return {}


# اسکیما، پوشش تله‌متری و تعداد تماس‌ها را بررسی می‌کند و فایل‌ها را می‌نویسد.
def main() -> None:
    """یک خروجی مرجع را به Parquet فشرده و JSONL قابل بررسی تحویل می‌دهد."""
    started = perf_counter()
    before = container_usage()
    settings = load_settings()
    if settings.output_dir.exists():
        raise FileExistsError(f"Output directory already exists: {settings.output_dir}")
    spark = SparkSession.builder.appName(f"Spark CDR {settings.dataset} Batch handoff").getOrCreate()

    try:
        spark.sparkContext.setLogLevel("WARN")
        inventory, telemetry = read_references(spark, settings)
        raw = read_raw_calls(spark, settings)
        input_calls = raw.count()
        if input_calls != settings.expected_calls:
            raise ValueError(f"Expected {settings.expected_calls} raw calls; found {input_calls}.")
        metrics = batch_metrics(raw, inventory, telemetry)
        metrics.persist(StorageLevel.MEMORY_AND_DISK)
        try:
            all_calls = F.col("completed_calls") + F.col("dropped_calls") + F.col("failed_calls")
            out_of_range = F.greatest(*COUNTERS) > 65535
            stats = metrics.agg(
                F.count("*").alias("groups"),
                F.sum("input_calls").alias("calls"),
                F.count("latency_ms").alias("telemetry_matches"),
                F.count_if(
                    F.col("region_id").isNull() | F.col("window_start").isNull()
                    | (F.col("input_calls") != all_calls) | out_of_range
                ).alias("invalid_groups"),
            ).first()
            if not stats.calls or stats.calls > input_calls or stats.invalid_groups:
                raise ValueError(
                    f"Invalid Batch result for {input_calls} raw calls; accepted {stats.calls or 0}; "
                    f"invalid groups: {stats.invalid_groups}."
                )

            # فقط شمارنده‌های تاییدشده به نوع خروجی تبدیل می‌شوند و درصدها در نمایش ساخته می‌شوند.
            output = metrics.select(
                "cell_id", "window_start",
                *[F.col(name).cast("int").alias(name) for name in COUNTERS],
                "region_id", "technology", "capacity_mbps", "active", "latency_ms", "dl_mbps",
                "utilization_pct", "rsrp_dbm",
            )
            parquet = settings.output_dir / "metrics-parquet"
            jsonl = settings.output_dir / "metrics-jsonl"
            output.write.option("compression", "snappy").parquet(str(parquet))
            output.write.option("ignoreNullFields", False).json(str(jsonl))

            print(
                f"{settings.dataset} handoff | Source: {settings.source} | Calls: {stats.calls} | "
                f"Cell-minute rows: {stats.groups} | Telemetry matches: {stats.telemetry_matches}"
            )
            with_report_rates(output).select(
                "cell_id", "window_start", "completed_calls", "dropped_calls", "failed_calls",
                "region_id", "latency_ms", "utilization_pct", "drop_rate_pct", "fail_rate_pct",
            ).orderBy("cell_id", "window_start").show(5, truncate=False)
            elapsed = perf_counter() - started
            summary = {
                "dataset": settings.dataset,
                "source": settings.source,
                "input_calls": input_calls,
                "calls": stats.calls,
                "cell_minute_rows": stats.groups,
                "telemetry_matches": stats.telemetry_matches,
                "parquet_bytes": sum(part.stat().st_size for part in parquet.glob("part-*.parquet")),
                "jsonl_bytes": sum(part.stat().st_size for part in jsonl.glob("part-*.json")),
                "wall_seconds": round(elapsed, 3),
                "input_calls_per_second": round(input_calls / elapsed, 2),
            }
            after = container_usage()
            if after and before:
                summary["cgroup_version"] = after["cgroup_version"]
                summary["container_cpu_seconds"] = round(after["cpu_seconds"] - before["cpu_seconds"], 3)
                summary["container_peak_memory_bytes"] = after["peak_memory_bytes"]
            benchmark = settings.output_dir / "benchmark.json"
            benchmark.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
            print(json.dumps(summary, sort_keys=True))
        finally:
            metrics.unpersist()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
