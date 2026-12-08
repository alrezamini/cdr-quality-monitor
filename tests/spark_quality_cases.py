# حالت‌های مرزی اعتبارسنجی و تکرار را با نمونه‌های ساختگی کوچک در Spark بررسی می‌کند.
"""آزمون کنترل‌شدهٔ دسته‌بندی پیام‌های CDR روی Spark."""

import json

from pyspark.sql import SparkSession

from spark_cdr.quality import classify_records


# هر نمونه را به جواب مورد انتظار همان سطر مقایسه می‌کند.
def main() -> None:
    """کنترل می‌کند خطای JSON، نوع فیلد و تعارض محتوا درست شناخته شوند."""
    base = {
        "event_id": "DEMO",
        "subscriber_id": "DEMO-S",
        "cell_id": "CELL0001",
        "start_ts": "2026-01-01T00:00:00Z",
        "end_ts": "2026-01-01T00:00:00.000001Z",
        "outcome": "COMPLETED",
        "schema_version": 1,
        "extras": {"site": "test", "sequence": [1, 2]},
    }
    missing_time = {key: value for key, value in base.items() if key != "end_ts"}
    reversed_keys = dict(reversed(list(base.items())))
    cases = [
        ("{", "rejected", ["malformed_json"]),
        ("[1]", "rejected", ["non_object_json"]),
        (json.dumps(missing_time), "rejected", ["missing_field:end_ts"]),
        (json.dumps({**base, "end_ts": None}), "rejected", ["null_field:end_ts"]),
        (json.dumps({**base, "schema_version": "1"}), "rejected", ["invalid_type:schema_version"]),
        (json.dumps({**base, "end_ts": "2026-01-01T00:00:00+02:00"}), "rejected",
         ["invalid_timestamp:end_ts"]),
        (json.dumps({**base, "event_id": 7}), "rejected", ["invalid_type:event_id"]),
        (json.dumps({**base, "outcome": "WRONG"}), "rejected", ["invalid_outcome"]),
        (json.dumps(base), "accepted", []),
        (json.dumps({**reversed_keys, "start_ts": "2026-01-01T00:00:00+00:00"}),
         "duplicate", []),
        (json.dumps({**base, "end_ts": "2026-01-01T00:00:00.000002Z"}), "conflict",
         ["conflicting_event_id"]),
        (json.dumps({**base, "extras": {"site": "other", "sequence": [1, 2]}}), "conflict",
         ["conflicting_event_id"]),
        (json.dumps({**base, "end_ts": "2026-01-01T00:00:00.000002Z"}), "duplicate", []),
    ]
    spark = SparkSession.builder.appName("Spark CDR quality regression cases").getOrCreate()
    try:
        spark.sparkContext.setLogLevel("WARN")
        source = spark.createDataFrame(
            [(index, row[0]) for index, row in enumerate(cases, start=1)],
            "line_number INT, raw STRING",
        )
        inventory = spark.createDataFrame([("CELL0001",)], "cell_id STRING")
        ordered = classify_records(source, inventory).orderBy("line_number").collect()
        actual = [(row.status, row.reasons) for row in ordered]
        expected = [(status, reasons) for _, status, reasons in cases]
        if actual != expected:
            details = [(position, a, e) for position, (a, e) in enumerate(zip(actual, expected), start=1) if a != e]
            raise ValueError(f"Quality rule mismatches: {details}")
        print(f"VERIFIED: {len(cases)} Spark quality edge cases.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
