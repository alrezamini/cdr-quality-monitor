# این فایل درستی نتیجهٔ بررسی روی دادهٔ واقعی DEV را آزمایش می‌کند.
"""این فایل درستی نتیجهٔ بررسی روی دادهٔ واقعی DEV را آزمایش می‌کند."""
import unittest

from tools.profiling.cli import SOURCE, profile
from tools.profiling.reader import load_inventory, verify_dev_manifest


class DevAcceptance(unittest.TestCase):
    # تعداد و هش فایل‌ها را می‌سنجد و جمع جدول‌های DEV را با شمارش کل مقایسه می‌کند.
    def test_manifest_and_report_totals(self):
        """تعداد و هش فایل‌ها را می‌سنجد و جمع جدول‌های DEV را با شمارش کل مقایسه می‌کند."""
        manifest = verify_dev_manifest(SOURCE)
        self.assertEqual(len(manifest["sha256"]), 4)
        cells = load_inventory(SOURCE / "cell_inventory.csv")
        self.assertEqual(len(cells), manifest["stats"]["cells"])

        report = profile(SOURCE / "cdr.jsonl.gz", cells)
        input_count = report["input"]["records"]
        statuses = report["counts"]
        self.assertEqual(input_count, 10_000)
        self.assertEqual(input_count, manifest["stats"]["primary_rows"])
        self.assertEqual(input_count, sum(statuses.values()))
        self.assertEqual(report["duplicates"]["unique_event_ids"], statuses["accepted"])

        distribution = report["distribution"]
        for field in ("records_per_cell", "records_per_minute_utc", "outcomes"):
            self.assertEqual(sum(distribution[field].values()), statuses["accepted"])
        self.assertEqual(
            distribution["records_per_minute_utc"],
            {minute: sum(cells.values()) for minute, cells in distribution["records_per_cell_per_minute_utc"].items()},
        )
        self.assertEqual(
            distribution["records_per_cell"],
            {cell: sum(minutes.get(cell, 0) for minutes in distribution["records_per_cell_per_minute_utc"].values())
             for cell in cells},
        )
        for name, count in (("after_dedup", statuses["accepted"]), ("before_dedup", input_count - statuses["rejected"])):
            self.assertEqual(sum(entry["records"] for entry in report["event_time"][name]["histogram"]), count)
        coverage = distribution["window_coverage"]
        self.assertEqual(coverage["possible_cell_minutes"], coverage["observed_cell_minutes"] + coverage["missing_cell_minutes"])
        self.assertNotIn("line_details", report)
