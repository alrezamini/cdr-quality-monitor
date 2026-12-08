# این فایل محاسبهٔ صدک را در حالت‌های مرزی آزمایش می‌کند.
"""این فایل محاسبهٔ صدک را در حالت‌های مرزی آزمایش می‌کند."""
import unittest

from tools.profiling.statistics import summarize


class PercentileTest(unittest.TestCase):
    # صدک را در نقطهٔ مرزی فراوانی و میانه را با عدد معلوم می‌سنجد.
    def test_exact_nearest_rank_on_frequency_boundary(self):
        """صدک را در نقطهٔ مرزی فراوانی و میانه را با عدد معلوم می‌سنجد."""
        result = summarize({0: 50, 20: 45, 70: 4, 80: 1})
        self.assertEqual(result["percentiles"], {"P50": 0, "P90": 20, "P95": 20, "P99": 70, "P99.9": 80})
        self.assertEqual(result["median"], 10)

    # خروجی دادهٔ خالی و دادهٔ تک‌مقداری را بررسی می‌کند.
    def test_empty_and_single_observation(self):
        """خروجی دادهٔ خالی و دادهٔ تک‌مقداری را بررسی می‌کند."""
        self.assertIsNone(summarize({})["percentiles"]["P99.9"])
        self.assertEqual(summarize({21: 1})["stddev_population"], 0)
        self.assertEqual(summarize({21: 1})["percentiles"]["P99.9"], 21)
