# این فایل نسخه‌های تکراری یا متفاوتِ یک شناسهٔ تماس را تشخیص می‌دهد.
"""این فایل نسخه‌های تکراری یا متفاوتِ یک شناسهٔ تماس را تشخیص می‌دهد."""

from collections import Counter

from .statistics import summarize
from .temporal import MICROS, MICROS_PER_SECOND


class Duplicates:
    # جدول نسخه‌ها و شمارندهٔ فاصله‌های زمانی و فاصلهٔ سطرها را می‌سازد.
    def __init__(self):
        """جدول نسخه‌ها و شمارندهٔ فاصله‌های زمانی و فاصلهٔ سطرها را می‌سازد."""
        self.events = {}
        self.line_distances = {"exact_duplicate": Counter(), "conflict": Counter()}
        self.time_differences = {"exact_duplicate": Counter(), "conflict": Counter()}
        self.per_id = Counter()
        self.by_cell = {"exact_duplicate": Counter(), "conflict": Counter()}

    # تماس تازه را با نسخه‌های قبلی همان شناسه مقایسه و وضعیت آن را ثبت می‌کند.
    def add(self, event, line_number):
        """تماس تازه را با نسخه‌های قبلی همان شناسه مقایسه و وضعیت آن را ثبت می‌کند.

        Args:
            event: رویداد اعتبارسنجی‌شدهٔ تماس.
            line_number: شمارهٔ سطر رویداد در فایل ورودی.

        Returns:
            وضعیت رکورد به صورت accepted، exact_duplicate یا conflict.
        """
        first_line, first_time, variants = self.events.setdefault(
            event.event_id, (line_number, event.end_ts, {})
        )
        if event.payload in variants:
            reference_line = variants[event.payload]
            reference_time = event.end_ts
            status = "exact_duplicate"
        else:
            variants[event.payload] = line_number
            if line_number == first_line:
                return "accepted"
            reference_line, reference_time = first_line, first_time
            status = "conflict"

        self.line_distances[status][line_number - reference_line] += 1
        self.time_differences[status][(event.end_ts - reference_time) // MICROS] += 1
        self.per_id[event.event_id] += 1
        self.by_cell[status][event.cell_id] += 1
        return status

    # تعداد شناسه‌ها و فاصلهٔ نسخه‌های تکراری یا متعارض را گزارش می‌کند.
    def report(self):
        """تعداد شناسه‌ها و فاصلهٔ نسخه‌های تکراری یا متعارض را گزارش می‌کند.

        Returns:
            آمار شناسه‌ها و نسخه‌های تکراری یا متعارض.
        """
        return {
            "unique_event_ids": len(self.events),
            "distinct_payloads": sum(len(variants) for _, _, variants in self.events.values()),
            "event_ids_by_repeat_count": dict(sorted(Counter(self.per_id.values()).items())),
            "by_kind": {
                kind: {
                    "by_cell": dict(self.by_cell[kind]),
                    "reference": "first occurrence of matching variant" if kind == "exact_duplicate" else "first accepted occurrence of event_id",
                    "line_distance": summarize(self.line_distances[kind]),
                    "line_distance_histogram": dict(sorted(self.line_distances[kind].items())),
                    "signed_end_ts_difference_seconds": summarize(self.time_differences[kind], MICROS_PER_SECOND),
                    "signed_end_ts_difference_histogram_microseconds": dict(sorted(self.time_differences[kind].items())),
                }
                for kind in self.line_distances
            },
        }
