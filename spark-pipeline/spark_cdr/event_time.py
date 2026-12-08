# شمارش پنجره‌های یک‌دقیقه‌ای Stream را بر پایهٔ زمان پایان تماس می‌سازد.
"""محاسبهٔ آزمایشی پنجره‌های زمانی با Watermark در Spark."""

from pyspark.sql import DataFrame, functions as F


# Watermark را روی همان فیلدی اعمال می‌کند که برای ساخت پنجره استفاده می‌شود.
def count_event_minutes(events: DataFrame, delay: str) -> DataFrame:
    """برای هر سلول و دقیقه، تعداد رویدادهای جریانی را محاسبه می‌کند.

    Args:
        events: DataFrame جریانی با cell_id و end_ts از نوع Timestamp.
        delay: فاصلهٔ Watermark در قالب Spark، مثل "4 minutes".

    Returns:
        جدول جریانی شامل cell_id، مرزهای window و call_count.
    """
    return (
        events.withWatermark("end_ts", delay)
        .groupBy("cell_id", F.window("end_ts", "1 minute"))
        .agg(F.count("*").alias("call_count"))
    )
