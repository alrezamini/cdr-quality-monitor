# پیشرفت کامل اجرای محدود را مستقل از تاریخچهٔ کوتاه Spark UI نگه می‌دارد.
"""جمع‌آوری گزارش همهٔ micro-batchهای هر اجرای تکمیل‌شدهٔ Spark."""

import json
from collections import defaultdict
from threading import Condition

from pyspark.sql.streaming import StreamingQuery, StreamingQueryListener


class SnapshotProgress(StreamingQueryListener):
    """رویدادهای async را بر اساس runId از هم جدا می‌کند."""

    # حافظهٔ هر اجرا را برای دریافت گزارش از thread listener آماده می‌کند.
    def __init__(self) -> None:
        """پیشرفت و علامت پایان هر Query را تحت قفل مستقل نگه می‌دارد."""
        self._changed = Condition()
        self._updates = defaultdict(list)
        self._terminated = set()

    # callback اجباریِ Spark برای آغاز Query را پیاده می‌کند.
    def onQueryStarted(self, event) -> None:
        """شروع از Spark می‌آید و ثبت پیشرفت با اولین micro-batch آغاز می‌شود."""

    # callback اجباریِ Spark برای Query بیکار را پیاده می‌کند.
    def onQueryIdle(self, event) -> None:
        """گزارش بیکاری در شمارش micro-batchهای تکمیل‌شده وارد نمی‌شود."""

    # هر پیشرفت را قبل از کوچک‌شدن تاریخچهٔ داخلی Spark حفظ می‌کند.
    def onQueryProgress(self, event) -> None:
        """گزارش یک micro-batch را برای runId همان اجرا ثبت می‌کند."""
        progress = event.progress
        entry = json.loads(progress.json)
        with self._changed:
            self._updates[str(progress.runId)].append(entry)

    # دریافت همهٔ رویدادهای پیش از پایان را به منتظر اعلام می‌کند.
    def onQueryTerminated(self, event) -> None:
        """پایان Query را ثبت و thread گزارش‌گیری را بیدار می‌کند."""
        with self._changed:
            self._terminated.add(str(event.runId))
            self._changed.notify_all()

    # تا رسیدن رویداد پایان، گزارش ناقص تحویل نمی‌دهد.
    def completed(self, query: StreamingQuery) -> list[dict]:
        """همهٔ micro-batchهای یک اجرای پایان‌یافته را به ترتیب دریافت برمی‌گرداند."""
        run_id = str(query.runId)
        with self._changed:
            if not self._changed.wait_for(lambda: run_id in self._terminated, timeout=30):
                raise TimeoutError(f"Progress listener did not receive termination for {run_id}.")
            return self._updates.pop(run_id, [])
