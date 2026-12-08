# این فایل چند ورودی معتبر و نامعتبر را برای تست اعتبارسنجی می‌سازد.
"""این فایل چند ورودی معتبر و نامعتبر را برای تست اعتبارسنجی می‌سازد."""
import json
import unittest

from tools.profiling.validation import Validation


# یک رکورد تماس معتبر می‌سازد و فیلدهای مشخص‌شده را جایگزین می‌کند.
def valid_row(**updates):
    """یک رکورد تماس معتبر می‌سازد و فیلدهای مشخص‌شده را جایگزین می‌کند.

    Args:
        updates: نام و مقدار فیلدهای جایگزین.

    Returns:
        دیکشنری تماس نمونه پس از اعمال فیلدهای جایگزین.
    """
    return {
        "event_id": "C1", "subscriber_id": "S1", "cell_id": "CELL0001",
        "start_ts": "2026-01-01T00:00:00Z", "end_ts": "2026-01-01T00:00:00Z",
        "outcome": "FAILED", "schema_version": 1, **updates,
    }


# رکورد نمونه را به بایت‌های JSON تبدیل می‌کند.
def raw(row):
    """رکورد نمونه را به بایت‌های JSON تبدیل می‌کند.

    Args:
        row: دیکشنری رکورد آزمایشی.

    Returns:
        بایت‌های UTF-8 نمایش JSON رکورد.
    """
    return json.dumps(row).encode("utf-8")


class ValidationTest(unittest.TestCase):
    # برای هر تست یک اعتبارسنج مستقل با یک سلول معتبر آماده می‌کند.
    def setUp(self):
        """برای هر تست یک اعتبارسنج مستقل با یک سلول معتبر آماده می‌کند."""
        self.validation = Validation({"CELL0001"})

    # می‌سنجد تماس صفرثانیه‌ای و دو شکل نوشتن UTC پذیرفته شوند.
    def test_valid_zero_duration_and_alt_utc_spelling(self):
        """می‌سنجد تماس صفرثانیه‌ای و دو شکل نوشتن UTC پذیرفته شوند."""
        first, errors = self.validation.inspect(raw(valid_row()))
        other, _ = self.validation.inspect(raw(valid_row(end_ts="2026-01-01T00:00:00.000+00:00")))
        self.assertEqual(errors, [])
        self.assertEqual(first.payload, other.payload)
        self.assertEqual(other.end_precision, 3)

    # رد شدن JSON خراب، متن نامعتبر و JSON غیرشیء را بررسی می‌کند.
    def test_malformed_and_nonobject_json(self):
        """رد شدن JSON خراب، متن نامعتبر و JSON غیرشیء را بررسی می‌کند."""
        for line in (b"{", b'{"a":1,"a":2}', b'{"x":NaN}', b"\xff", b""):
            with self.subTest(line=line):
                self.assertEqual(self.validation.inspect(line), (None, ["malformed_json"]))
        self.assertEqual(self.validation.inspect(b"[]"), (None, ["non_object_json"]))

    # چند خطای هم‌زمان در یک سطر می‌سازد و کامل بودن دلیل‌ها را می‌سنجد.
    def test_multiple_quality_errors_on_a_single_row(self):
        """چند خطای هم‌زمان در یک سطر می‌سازد و کامل بودن دلیل‌ها را می‌سنجد."""
        row = valid_row(outcome="OTHER", end_ts="2026-02-30T00:00:00Z", schema_version=True, cell_id="X")
        del row["event_id"]
        row["subscriber_id"] = None
        self.assertEqual(
            self.validation.inspect(raw(row)),
            (None, ["invalid_outcome", "invalid_timestamp:end_ts", "invalid_type:schema_version",
                    "missing_field:event_id", "null_field:subscriber_id", "unknown_cell"]),
        )
        self.assertEqual(self.validation.report()["field_presence"]["event_id"], 0)

    # رد شدن زمان غیر UTC و شروع تماس پس از زمان پایان را بررسی می‌کند.
    def test_offset_and_end_before_start(self):
        """رد شدن زمان غیر UTC و شروع تماس پس از زمان پایان را بررسی می‌کند."""
        _, errors = self.validation.inspect(raw(valid_row(end_ts="2026-01-01T00:00:00+02:00", schema_version=99)))
        self.assertEqual(errors, ["invalid_timestamp:end_ts", "unsupported_schema_version"])
        _, errors = self.validation.inspect(raw(valid_row(start_ts="2026-01-02T00:00:00Z")))
        self.assertEqual(errors, ["start_after_end"])
