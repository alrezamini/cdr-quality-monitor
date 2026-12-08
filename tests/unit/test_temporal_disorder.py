# این فایل محاسبهٔ بی‌نظمی زمانی را با مثال‌های کوچک آزمایش می‌کند.
"""این فایل محاسبهٔ بی‌نظمی زمانی را با مثال‌های کوچک آزمایش می‌کند."""
import unittest
from datetime import datetime, timedelta, timezone

from tools.profiling.temporal import Disorder, watermark_candidates


class DisorderTest(unittest.TestCase):
    # با چهار زمان پایان، توزیع تأخیر و شمارش بالاتر از آستانه را می‌سنجد.
    def test_file_order_example(self):
        """با چهار زمان پایان، توزیع تأخیر و شمارش بالاتر از آستانه را می‌سنجد."""
        start = datetime(2026, 1, 1, tzinfo=timezone.utc)
        disorder = Disorder()
        for seconds in (586, 623, 497, 560):
            disorder.add(start + timedelta(seconds=seconds), 0)

        result = disorder.report()
        self.assertEqual(
            result["histogram"],
            [{"delay_microseconds": 0, "records": 2},
             {"delay_microseconds": 63_000_000, "records": 1},
             {"delay_microseconds": 126_000_000, "records": 1}],
        )
        self.assertEqual(result["disorder_seconds"]["mean"], 47.25)
        self.assertEqual(watermark_candidates(disorder, disorder)[0]["before_dedup"]["above"], 2)

    # درستی گزارش خالی و حفظ دقت یک میکروثانیه را بررسی می‌کند.
    def test_microsecond_precision_and_empty_input(self):
        """درستی گزارش خالی و حفظ دقت یک میکروثانیه را بررسی می‌کند."""
        disorder = Disorder()
        self.assertEqual(watermark_candidates(disorder, disorder), [])
        start = datetime(2026, 1, 1, tzinfo=timezone.utc)
        disorder.add(start, 0)
        disorder.add(start - timedelta(microseconds=1), 6)
        self.assertEqual(disorder.report()["disorder_seconds"]["max"], 0.000001)
