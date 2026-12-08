# مرجع مستقل از استریم را با اعتبارسنجی، حذف تکرار دقیق و تجمیع Batch می‌سازد.
"""محاسبهٔ قطعی Batch از دادهٔ خام با قواعد مشترک کیفیت."""

from pyspark.sql import DataFrame, functions as F

from .metrics import build_metrics
from .quality import validate_records


# اولین نسخهٔ معتبر هر event_id را در ترتیب ورودی به‌عنوان رکورد مرجع نگه می‌دارد.
def batch_metrics(raw: DataFrame, inventory: DataFrame, telemetry: DataFrame) -> DataFrame:
    """همهٔ رکوردهای معتبر یکتا را بدون محدودیت Watermark تجمیع می‌کند.

    Args:
        raw: متن خام با کلید یکتای ترتیب ورودی.
        inventory: مرجع سلول برای اعتبارسنجی و غنی‌سازی.
        telemetry: مرجع تله‌متری یکتای هر سلول و دقیقه.

    Returns:
        مرجع Batch آمار سلول‌ـ‌دقیقه برای مقایسه و اصلاح استریم.
    """
    calls = (validate_records(raw, inventory).where(F.size("evidence_reasons") == 0)
             .groupBy("event_id")
             .agg(F.min_by(F.struct("cell_id", F.col("_end").alias("end_ts"), "outcome"),
                           "source_order").alias("call"))
             .select("call.*"))
    return build_metrics(calls, inventory, telemetry)
