# Fixture رسمی پنج‌خطی را در Spark اجرا می‌کند و نتیجه و رکوردهای ردشده را ذخیره می‌کند.
"""اجرای آزمون ایزولهٔ صحت CDR در فاز ۳."""

import json
from collections import Counter
from pathlib import Path

from pyspark.sql import SparkSession

from spark_cdr.config import load_settings
from spark_cdr.quality import classify_records
from spark_cdr.sources import read_inventory


# فایل کوچک Fixture را با شمارهٔ سطر ثابت برای Spark آماده می‌کند.
def read_fixture(spark: SparkSession, path: Path):
    """پنج سطر Fixture رسمی را به DataFrame آزمایشی تبدیل می‌کند.

    Args:
        spark: نشست Spark با منطقهٔ زمانی UTC.
        path: مسیر فایل JSONL آزمایشی.

    Returns:
        DataFrame با line_number و raw به همان ترتیب فایل.
    """
    raw = list(enumerate(path.read_text(encoding="utf-8").splitlines(), start=1))
    return spark.createDataFrame(raw, "line_number INT, raw STRING")


# خروجی Fixture را با جواب رسمی مقایسه و موارد نامعتبر را جدا ثبت می‌کند.
def main() -> None:
    """گزارش آزمون پنج‌خطی و فایل Quarantine را پس از تطبیق جواب می‌نویسد."""
    settings = load_settings()
    expected = [
        ("accepted", []),
        ("duplicate", []),
        ("rejected", ["unknown_cell"]),
        ("rejected", ["start_after_end"]),
        ("rejected", ["unsupported_schema_version"]),
    ]
    spark = SparkSession.builder.appName(f"Spark CDR {settings.dataset} quality fixture").getOrCreate()
    try:
        spark.sparkContext.setLogLevel("WARN")
        inventory = read_inventory(spark, settings.data_dir)
        lines = read_fixture(spark, settings.data_dir / "quality_fixture.jsonl")
        rows = classify_records(lines, inventory).orderBy("line_number").collect()
        if [(row.status, row.reasons) for row in rows] != expected:
            raise ValueError(f"Unexpected fixture statuses: {[(r.status, r.reasons) for r in rows]}")
        counts = Counter(row.status for row in rows)
        settings.output_dir.mkdir(parents=True, exist_ok=False)
        with (settings.output_dir / "quarantine.jsonl").open("w", encoding="utf-8") as output:
            for row in rows:
                if row.status in {"rejected", "conflict"}:
                    output.write(json.dumps(row.asDict(), ensure_ascii=False) + "\n")

        summary = {
            "input": len(rows),
            "accepted": counts["accepted"],
            "duplicate": counts["duplicate"],
            "rejected": counts["rejected"],
            "conflict": counts["conflict"],
        }
        (settings.output_dir / "summary.json").write_text(
            json.dumps(summary, indent=2) + "\n", encoding="utf-8"
        )
        print("Line | Event ID | Status | Reason")
        for row in rows:
            print(f"{row.line_number} | {row.event_id} | {row.status} | {', '.join(row.reasons) or '-'}")
        print(
            f"{settings.dataset} quality fixture | Input: {len(rows)} | Accepted: {counts['accepted']} | "
            f"Duplicate: {counts['duplicate']} | Rejected: {counts['rejected']} | "
            f"Conflict: {counts['conflict']}"
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
