# این فایل رکوردهای پذیرفته‌شده را به تفکیک سلول و دقیقه می‌شمارد.
"""این فایل رکوردهای پذیرفته‌شده را به تفکیک سلول و دقیقه می‌شمارد."""

from collections import Counter, defaultdict
from datetime import timedelta

from .statistics import summarize
from .validation import OUTCOMES

MINUTE = timedelta(minutes=1)


class Distribution:
    # شمارنده‌های سلول، دقیقه و نتیجهٔ تماس را آماده می‌کند.
    def __init__(self, cells):
        """شمارنده‌های سلول، دقیقه و نتیجهٔ تماس را آماده می‌کند.

        Args:
            cells: مجموعهٔ شناسه‌های معتبر سلول.
        """
        self.cells = sorted(cells)
        self.outcomes = defaultdict(Counter)
        self.by_minute = Counter()
        self.by_cell_minute = defaultdict(Counter)

    # یک تماس را در دقیقهٔ پایان، سلول و گروه نتیجهٔ خودش می‌شمارد.
    def add(self, event):
        """یک تماس را در دقیقهٔ پایان، سلول و گروه نتیجهٔ خودش می‌شمارد.

        Args:
            event: رویداد اعتبارسنجی‌شدهٔ تماس.
        """
        minute = event.end_ts.replace(second=0, microsecond=0)
        self.by_minute[minute] += 1
        self.by_cell_minute[minute][event.cell_id] += 1
        self.outcomes[event.cell_id][event.outcome] += 1

    # شمارش‌ها، پراکندگی بار و دقیقه‌های بدون داده را خلاصه می‌کند.
    def report(self):
        """شمارش‌ها، پراکندگی بار و دقیقه‌های بدون داده را خلاصه می‌کند.

        Returns:
            شمارش‌ها، آمار پراکندگی بار و پوشش پنجره‌های یک‌دقیقه‌ای.
        """
        count_per_cell = {cell: sum(self.outcomes[cell].values()) for cell in self.cells}
        total = sum(self.by_minute.values())
        if self.by_minute:
            first, last = min(self.by_minute), max(self.by_minute)
            minutes = (last - first) // MINUTE + 1
        else:
            first, last, minutes = None, None, 0
        present_pairs = sum(map(len, self.by_cell_minute.values()))
        missing_pairs = len(self.cells) * minutes - present_pairs
        cell_frequency = Counter(count_per_cell.values())
        pair_frequency = Counter(count for cells in self.by_cell_minute.values() for count in cells.values())
        if missing_pairs:
            pair_frequency[0] = missing_pairs
        cell_summary = summarize(cell_frequency)
        return {
            "records": total,
            "records_per_cell": count_per_cell,
            "records_per_minute_utc": {key.isoformat(): count for key, count in sorted(self.by_minute.items())},
            "records_per_cell_per_minute_utc": {
                key.isoformat(): dict(sorted(counts.items())) for key, counts in sorted(self.by_cell_minute.items())
            },
            "outcomes_by_cell": {cell: {outcome: self.outcomes[cell][outcome] for outcome in OUTCOMES} for cell in self.cells},
            "outcomes": {outcome: sum(self.outcomes[cell][outcome] for cell in self.cells) for outcome in OUTCOMES},
            "skew": {
                "cell": cell_summary,
                "cell_minute_including_zero": summarize(pair_frequency),
                "maximum_to_mean_cell_ratio": cell_summary["max"] / cell_summary["mean"] if total else None,
                "top_cells": sorted(count_per_cell.items(), key=lambda item: (-item[1], item[0]))[:10],
            },
            "window_coverage": {
                "first_minute_utc": first.isoformat() if first is not None else None,
                "last_minute_utc": last.isoformat() if last is not None else None,
                "minutes_in_range": minutes,
                "observed_minutes": len(self.by_minute),
                "empty_minutes": minutes - len(self.by_minute),
                "possible_cell_minutes": len(self.cells) * minutes,
                "observed_cell_minutes": present_pairs,
                "missing_cell_minutes": missing_pairs,
            },
        }
