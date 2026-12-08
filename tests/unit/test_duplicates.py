# این فایل تشخیص تکرار و تعارض را آزمایش می‌کند.
"""این فایل تشخیص تکرار و تعارض را آزمایش می‌کند."""
import unittest

from tools.profiling.duplicates import Duplicates
from tools.profiling.validation import Validation

from unit.test_validation import raw, valid_row


class DuplicateTest(unittest.TestCase):
    # با چند نسخه از یک تماس، وضعیت هر نسخه و فاصلهٔ آن از رکورد مرجع را می‌سنجد.
    def test_matching_variant_and_conflict_references(self):
        """با چند نسخه از یک تماس، وضعیت هر نسخه و فاصلهٔ آن از رکورد مرجع را می‌سنجد."""
        validation = Validation({"CELL0001"})
        first, _ = validation.inspect(raw(valid_row()))
        conflict, _ = validation.inspect(raw(valid_row(end_ts="2026-01-01T00:00:02Z")))
        duplicate, errors = validation.inspect(raw(valid_row(end_ts="2026-01-01T00:00:02.0+00:00")))
        self.assertEqual(errors, [])
        state = Duplicates()
        self.assertEqual(state.add(first, 1), "accepted")
        self.assertEqual(state.add(first, 3), "exact_duplicate")
        self.assertEqual(state.add(conflict, 6), "conflict")
        self.assertEqual(state.add(duplicate, 7), "exact_duplicate")
        result = state.report()
        self.assertEqual(result["unique_event_ids"], 1)
        self.assertEqual(result["distinct_payloads"], 2)
        self.assertEqual(result["event_ids_by_repeat_count"], {3: 1})
        self.assertEqual(result["by_kind"]["exact_duplicate"]["line_distance_histogram"], {1: 1, 2: 1})
        self.assertEqual(result["by_kind"]["conflict"]["line_distance_histogram"], {5: 1})
        self.assertEqual(result["by_kind"]["conflict"]["signed_end_ts_difference_histogram_microseconds"], {2_000_000: 1})
