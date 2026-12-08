# تماس‌ها را به دقیقهٔ UTC گروه‌بندی می‌کند و اطلاعات دو فایل مرجع را اضافه می‌کند.
"""ساخت آمار هر سلول و دقیقه و درصدهای گزارش DEV."""

from pyspark.sql import Column, DataFrame, functions as F


COUNTERS = ("completed_calls", "dropped_calls", "failed_calls")


# شمارنده‌های اصلی CDR را برای مسیر فایل و Stream با یک تعریف می‌سازد.
def outcome_counts() -> tuple[Column, ...]:
    """عبارت‌های تجمیعی سه وضعیت CDR را می‌سازد.

    Returns:
        سه ستون تجمیعی برای شمارش COMPLETED، DROPPED و FAILED.
    """
    return tuple(
        F.count_if(F.col("outcome") == outcome).alias(counter)
        for outcome, counter in zip(("COMPLETED", "DROPPED", "FAILED"), COUNTERS)
    )


# مشخصات سلول و وضعیت تله‌متری را بعد از شمارش به هر پنجره اضافه می‌کند.
def enrich_windows(windows: DataFrame, inventory: DataFrame, telemetry: DataFrame) -> DataFrame:
    """آمار پنجره را با دو مرجع یکتا پیوند می‌دهد.

    Args:
        windows: جدول آمار با cell_id و window_start.
        inventory: مرجع یکتای اطلاعات سلول.
        telemetry: نمونه‌های یکتای سلول و دقیقه.

    Returns:
        جدول غنی‌شده‌ای که نبود تله‌متری تعداد ردیف‌های آن را تغییر نمی‌دهد.
    """
    return windows.join(F.broadcast(inventory), "cell_id", "left").join(
        telemetry, ["cell_id", "window_start"], "left"
    )


# رکوردهای تماس را بر اساس سلول، دقیقهٔ پایان و نتیجه جمع می‌کند.
def build_metrics(calls: DataFrame, inventory: DataFrame, telemetry: DataFrame) -> DataFrame:
    """ابتدا شمارش تماس را انجام می‌دهد و سپس دو مرجع را به آمار می‌پیوندد.

    Args:
        calls: رکوردهای CDR خوانده‌شده از Kafka یا فایل.
        inventory: جدول یکتای مشخصات سلول‌ها.
        telemetry: جدول یکتای تله‌متری سلول و دقیقه.

    Returns:
        جدول غنی‌شده همراه شمارش‌های لازم برای کنترل خروجی.
    """
    per_minute = (
        calls.withColumn("window_start", F.date_trunc("minute", F.try_to_timestamp("end_ts")))
        .groupBy("cell_id", "window_start")
        .agg(
            F.count("*").alias("input_calls"),
            *outcome_counts(),
        )
    )
    return enrich_windows(per_minute, inventory, telemetry)


# درصد را با اعشار ثابت محاسبه و با دقت دو رقم گرد می‌کند.
def report_rate(numerator: Column, denominator: Column) -> Column:
    """نرخ درصدی را برای گزارش می‌سازد و مخرج صفر را نامشخص می‌گذارد.

    Args:
        numerator: شمارندهٔ صورت کسر.
        denominator: شمارندهٔ مخرج کسر.

    Returns:
        ستون Decimal با دو رقم اعشار، یا null اگر مخرج صفر باشد.
    """
    raw = numerator.cast("decimal(12,0)") * F.lit(100) / denominator.cast("decimal(12,0)")
    return F.when(denominator > 0, F.round(raw, 2).cast("decimal(5,2)"))


# نمونهٔ اصلی ارائه را با درصدهای محاسبه‌شده به جدول خروجی اضافه می‌کند.
def with_report_rates(frame: DataFrame) -> DataFrame:
    """نرخ قطع و عدم برقراری را برای نمایش، از شمارنده‌های ذخیره‌شده می‌سازد.

    Args:
        frame: خروجی غنی‌شدهٔ سلول و دقیقه.

    Returns:
        همان آمار با دو ستون درصدی قابل نمایش.
    """
    established = F.col("completed_calls") + F.col("dropped_calls")
    return frame.withColumn("drop_rate_pct", report_rate(F.col("dropped_calls"), established)).withColumn(
        "fail_rate_pct", report_rate(F.col("failed_calls"), established + F.col("failed_calls"))
    )
