# این فایل اندازه می‌گیرد هر رکورد نسبت به جدیدترین زمانِ قبلاً دیده‌شده چقدر عقب است.
"""این فایل اندازه می‌گیرد هر رکورد نسبت به جدیدترین زمانِ قبلاً دیده‌شده چقدر عقب است."""

from collections import Counter
from datetime import timedelta

from .statistics import summarize

MICROS = timedelta(microseconds=1)
MICROS_PER_SECOND = 1_000_000


class Disorder:
    # شمارنده‌ها و متغیرهای کمترین و بیشترین زمان پایان را آماده می‌کند.
    def __init__(self):
        """شمارنده‌ها و متغیرهای کمترین و بیشترین زمان پایان را آماده می‌کند."""
        self.minimum = self.maximum = None
        self.frequencies = Counter()
        self.precisions = Counter()

    # فاصلهٔ زمانی این رکورد را ثبت می‌کند و بیشترین زمان دیده‌شده را به‌روز می‌کند.
    def add(self, event_time, precision):
        """فاصلهٔ زمانی این رکورد را ثبت می‌کند و بیشترین زمان دیده‌شده را به‌روز می‌کند.

        Args:
            event_time: زمان پایان تماس.
            precision: تعداد رقم اعشاری زمان در متن ورودی.
        """
        delay = 0 if self.maximum is None else max(0, (self.maximum - event_time) // MICROS)
        self.frequencies[delay] += 1
        self.precisions[precision] += 1
        self.minimum = event_time if self.minimum is None else min(self.minimum, event_time)
        self.maximum = event_time if self.maximum is None else max(self.maximum, event_time)

    # بازهٔ زمان، دقت timestamp و توزیع بی‌نظمی را برمی‌گرداند.
    def report(self):
        """بازهٔ زمان، دقت timestamp و توزیع بی‌نظمی را برمی‌گرداند.

        Returns:
            بازهٔ زمان، دقت زمان و توزیع بی‌نظمی.
        """
        summary = summarize(self.frequencies, MICROS_PER_SECOND)
        return {
            "minimum_end_ts": self.minimum.isoformat() if self.minimum is not None else None,
            "maximum_end_ts": self.maximum.isoformat() if self.maximum is not None else None,
            "range_seconds": (self.maximum - self.minimum).total_seconds() if self.maximum is not None else None,
            "timestamp_precision_digits": dict(sorted(self.precisions.items())),
            "disorder_seconds": summary,
            "histogram": [
                {"delay_microseconds": delay, "records": count}
                for delay, count in sorted(self.frequencies.items())
            ],
        }


# برای چند آستانهٔ آزمایشی Watermark، پوشش داده را قبل و بعد از حذف تکرار می‌سنجد.
def watermark_candidates(before, after):
    """برای چند آستانهٔ آزمایشی Watermark، پوشش داده را قبل و بعد از حذف تکرار می‌سنجد.

    Args:
        before: آمار رکوردهای معتبر پیش از حذف تکرار.
        after: آمار رکوردهای پذیرفته‌شده پس از حذف تکرار.

    Returns:
        فهرست آستانه‌ها و پوشش قبل و بعد از حذف تکرار.
    """
    if not before.frequencies:
        return []

    summary = summarize(before.frequencies)
    thresholds = {"20-second reference": 20 * MICROS_PER_SECOND}
    thresholds.update({key: int(summary["percentiles"][key]) for key in ("P95", "P99", "P99.9")})
    thresholds["Maximum observed"] = int(summary["max"])

    # می‌شمارد چند رکورد بالاتر از آستانه هستند و چند درصد پوشش داده می‌شوند.
    def coverage(disorder, limit):
        """می‌شمارد چند رکورد بالاتر از آستانه هستند و چند درصد پوشش داده می‌شوند.

        Args:
            disorder: آمار بی‌نظمی برای یک گروه از رکوردها.
            limit: آستانهٔ بی‌نظمی به میکروثانیه.

        Returns:
            تعداد کل، تعداد بالاتر از آستانه و سهم پوشش.
        """
        total = sum(disorder.frequencies.values())
        above = sum(count for delay, count in disorder.frequencies.items() if delay > limit)
        return {"records": total, "above": above, "covered_fraction": (total - above) / total if total else None}

    return [
        {"basis": basis, "seconds": limit / MICROS_PER_SECOND,
         "before_dedup": coverage(before, limit), "after_dedup": coverage(after, limit)}
        for basis, limit in thresholds.items()
    ]
