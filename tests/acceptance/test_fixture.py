# این فایل بررسی می‌کند نمونهٔ خطا همان نتیجهٔ مورد انتظار را به دست می‌دهد.
"""این فایل بررسی می‌کند نمونهٔ خطا همان نتیجهٔ مورد انتظار را به دست می‌دهد."""
import unittest

from tools.profiling.cli import SOURCE, profile
from tools.profiling.reader import load_inventory


class FixtureAcceptance(unittest.TestCase):
    # پنج خط نمونه را جدا پردازش می‌کند و وضعیت و دلیل رد هر خط را می‌سنجد.
    def test_isolated_result_and_every_reject_reason(self):
        """پنج خط نمونه را جدا پردازش می‌کند و وضعیت و دلیل رد هر خط را می‌سنجد."""
        cells = load_inventory(SOURCE / "cell_inventory.csv")
        report = profile(SOURCE / "quality_fixture.jsonl", cells, include_line_details=True)
        self.assertEqual(report["input"]["records"], 5)
        self.assertEqual(report["counts"], {"accepted": 1, "exact_duplicate": 1, "conflict": 0, "rejected": 3})
        self.assertEqual(
            report["line_details"],
            [
                {"line": 1, "status": "accepted", "reasons": []},
                {"line": 2, "status": "exact_duplicate", "reasons": []},
                {"line": 3, "status": "rejected", "reasons": ["unknown_cell"]},
                {"line": 4, "status": "rejected", "reasons": ["start_after_end"]},
                {"line": 5, "status": "rejected", "reasons": ["unsupported_schema_version"]},
            ],
        )
        self.assertEqual(report["distribution"]["records"], 1)
        self.assertEqual(report["duplicates"]["by_kind"]["exact_duplicate"]["line_distance_histogram"], {1: 1})
