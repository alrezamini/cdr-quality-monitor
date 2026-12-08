# این فایل شمارش رکوردها در سلول و دقیقه را آزمایش می‌کند.
"""این فایل شمارش رکوردها در سلول و دقیقه را آزمایش می‌کند."""
import unittest

from tools.profiling.distribution import Distribution
from tools.profiling.validation import Validation

from unit.test_validation import raw, valid_row


class DistributionTest(unittest.TestCase):
    # با دو تماس بررسی می‌کند دقیقهٔ خالی و سلولِ بدون تماس درست شمرده شوند.
    def test_empty_minute_and_missing_cell_combinations(self):
        """با دو تماس بررسی می‌کند دقیقهٔ خالی و سلولِ بدون تماس درست شمرده شوند."""
        cells = {"CELL0001", "CELL0002"}
        validation = Validation(cells)
        distribution = Distribution(cells)
        for end in ("2026-01-01T00:00:59.999999Z", "2026-01-01T00:02:00Z"):
            event, _ = validation.inspect(raw(valid_row(end_ts=end)))
            distribution.add(event)
        report = distribution.report()
        coverage = report["window_coverage"]
        self.assertEqual((coverage["minutes_in_range"], coverage["empty_minutes"]), (3, 1))
        self.assertEqual((coverage["possible_cell_minutes"], coverage["missing_cell_minutes"]), (6, 4))
        self.assertEqual(report["records_per_cell"], {"CELL0001": 2, "CELL0002": 0})
        self.assertEqual(report["skew"]["cell_minute_including_zero"]["median"], 0)
        self.assertEqual(report["outcomes"]["FAILED"], 2)
