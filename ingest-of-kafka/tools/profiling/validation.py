# این فایل هر پیام DEV را می‌خواند و درستی فیلدهای تماس را بررسی می‌کند.
"""این فایل هر پیام DEV را می‌خواند و درستی فیلدهای تماس را بررسی می‌کند."""

import json
import re
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

FIELDS = ("event_id", "subscriber_id", "cell_id", "start_ts", "end_ts", "outcome", "schema_version")
OUTCOMES = ("COMPLETED", "DROPPED", "FAILED")
UTC_TIMESTAMP = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.([0-9]{1,6}))?(?:Z|\+00:00)")


@dataclass(frozen=True)
class Event:
    event_id: str
    cell_id: str
    end_ts: datetime
    outcome: str
    end_precision: int
    payload: str


# شیء JSON را می‌سازد و اگر یک کلید دوبار نوشته شده باشد خطا می‌دهد.
def unique_object(pairs):
    """شیء JSON را می‌سازد و اگر یک کلید دوبار نوشته شده باشد خطا می‌دهد.

    Args:
        pairs: زوج‌های کلید و مقدار در ترتیب خواندن از JSON.

    Returns:
        دیکشنری ساخته‌شده از زوج‌های ورودی.

    Raises:
        ValueError: اگر یک کلید بیش از یک بار در یک شیء آمده باشد.
    """
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON key {key!r}")
        result[key] = value
    return result


# مقدارهای خارج از استاندارد JSON مثل NaN را رد می‌کند.
def reject_constant(value):
    """مقدارهای خارج از استاندارد JSON مثل NaN را رد می‌کند.

    Args:
        value: مقدار غیرمجاز JSON مانند NaN.

    Raises:
        ValueError: همیشه، چون مقدار ورودی طبق استاندارد JSON مجاز نیست.
    """
    raise ValueError(f"non-standard JSON constant {value}")


# زمان UTC را به datetime تبدیل می‌کند و دقت اعشار ورودی را نگه می‌دارد.
def parse_timestamp(value):
    """زمان UTC را به datetime تبدیل می‌کند و دقت اعشار ورودی را نگه می‌دارد.

    Args:
        value: متن زمان پایان یا شروع تماس در UTC.

    Returns:
        زوجِ زمان پردازش‌شده و تعداد رقم‌های اعشار متن ورودی.

    Raises:
        ValueError: اگر قالب، تاریخ یا زمان UTC معتبر نباشد.
    """
    match = UTC_TIMESTAMP.fullmatch(value)
    if not match:
        raise ValueError("Expected a UTC timestamp with up to six fractional digits")
    fraction = match[1] or ""
    normalized = f"{value[:19]}.{fraction.ljust(6, '0')}+00:00"
    return datetime.fromisoformat(normalized), len(fraction)


# نام نوع هر مقدار را به شکل قابل استفاده در گزارش برمی‌گرداند.
def json_type(value):
    """نام نوع هر مقدار را به شکل قابل استفاده در گزارش برمی‌گرداند.

    Args:
        value: مقدار خوانده‌شده از JSON.

    Returns:
        نام نوع مقدار برای گزارش JSON.
    """
    return {
        str: "string", int: "integer", float: "number", bool: "boolean",
        list: "array", dict: "object", type(None): "null",
    }[type(value)]


class Validation:
    # فهرست سلول‌ها و شمارنده‌های کنترل کیفیت را آماده می‌کند.
    def __init__(self, cells):
        """فهرست سلول‌ها و شمارنده‌های کنترل کیفیت را آماده می‌کند.

        Args:
            cells: مجموعهٔ شناسه‌های معتبر سلول.
        """
        self.cells = cells
        self.field_presence = Counter()
        self.field_types = defaultdict(Counter)
        self.versions = Counter()
        self.outcomes = Counter()
        self.reasons = Counter()
        self.json_objects = 0

    # یک سطر را parse می‌کند و رویداد معتبر یا دلیل‌های رد آن را برمی‌گرداند.
    def inspect(self, raw):
        """یک سطر را parse می‌کند و رویداد معتبر یا دلیل‌های رد آن را برمی‌گرداند.

        Args:
            raw: بایت‌های یک سطر ورودی JSONL.

        Returns:
            زوجِ رویداد و دلیل‌ها. رویداد برای رکورد نامعتبر None است.
        """
        try:
            row = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_object, parse_constant=reject_constant)
        except (ValueError, RecursionError):
            return self.reject({"malformed_json"})
        if not isinstance(row, dict):
            return self.reject({"non_object_json"})

        self.json_objects += 1
        for field in row:
            self.field_presence[field] += 1
            self.field_types[field][json_type(row[field])] += 1
        if type(row.get("schema_version")) is int:
            self.versions[str(row["schema_version"])] += 1
        if isinstance(row.get("outcome"), str):
            self.outcomes[row["outcome"]] += 1

        errors = set()
        timestamps = {}
        for field in FIELDS:
            if field not in row:
                errors.add(f"missing_field:{field}")
                continue
            value = row[field]
            if value is None:
                errors.add(f"null_field:{field}")
                continue
            expected_type = int if field == "schema_version" else str
            if type(value) is not expected_type:
                errors.add(f"invalid_type:{field}")
                continue
            if field in ("event_id", "subscriber_id", "cell_id") and not value.strip():
                errors.add(f"empty_field:{field}")
            elif field == "cell_id" and value not in self.cells:
                errors.add("unknown_cell")
            elif field == "schema_version" and value != 1:
                errors.add("unsupported_schema_version")
            elif field == "outcome" and value not in OUTCOMES:
                errors.add("invalid_outcome")
            elif field in ("start_ts", "end_ts"):
                try:
                    timestamps[field] = parse_timestamp(value)
                except ValueError:
                    errors.add(f"invalid_timestamp:{field}")

        if len(timestamps) == 2 and timestamps["start_ts"][0] > timestamps["end_ts"][0]:
            errors.add("start_after_end")
        if "end_ts" in timestamps and timestamps["end_ts"][0] > datetime.now(timezone.utc) + timedelta(minutes=10):
            errors.add("future_timestamp")
        if errors:
            return self.reject(errors)

        end, precision = timestamps["end_ts"]
        canonical = {**row, **{key: stamp.isoformat() for key, (stamp, _) in timestamps.items()}}
        try:
            payload = json.dumps(canonical, sort_keys=True, ensure_ascii=True, separators=(",", ":"), allow_nan=False)
        except (ValueError, RecursionError):
            return self.reject({"invalid_json_value"})
        return Event(row["event_id"], row["cell_id"], end, row["outcome"], precision, payload), []

    # دلیل‌های رد را ثبت می‌کند و نتیجهٔ نامعتبر برمی‌گرداند.
    def reject(self, errors):
        """دلیل‌های رد را ثبت می‌کند و نتیجهٔ نامعتبر برمی‌گرداند.

        Args:
            errors: دلیل‌های رد شدن رکورد.

        Returns:
            زوجِ None و فهرست مرتب دلیل‌های رد.
        """
        self.reasons.update(errors)
        return None, sorted(errors)

    # شمارش فیلدها، نوع مقادیر، نسخه‌ها و دلیل‌های رد را گزارش می‌کند.
    def report(self):
        """شمارش فیلدها، نوع مقادیر، نسخه‌ها و دلیل‌های رد را گزارش می‌کند.

        Returns:
            شمارش اشیا، حضور و نوع فیلدها، نسخه‌ها، نتایج و خطاها.
        """
        return {
            "json_objects": self.json_objects,
            "field_presence": {key: self.field_presence[key] for key in sorted(set(FIELDS) | self.field_presence.keys())},
            "field_types": {key: dict(self.field_types[key]) for key in sorted(self.field_presence)},
            "integer_schema_versions": dict(self.versions),
            "observed_string_outcomes": dict(self.outcomes),
            "reasons": dict(self.reasons),
        }
