# خروجی JSONL نسبت به شمارش و پیوند مستقل Python روی مجموعهٔ انتخاب‌شده بررسی می‌شود.
"""آزمون مستقل هر ردیف خروجی Spark در برابر سه فایل اصلی مجموعه."""

import argparse
import csv
import gzip
import json
from collections import Counter
from datetime import datetime
from pathlib import Path


# قالب زمان را به رشتهٔ دقیق دقیقهٔ UTC برای مقایسه تبدیل می‌کند.
def utc_minute(value: str) -> str:
    """زمان یک رویداد را به ابتدای دقیقهٔ UTC تبدیل می‌کند.

    Args:
        value: رشتهٔ ISO زمان رویداد.

    Returns:
        زمان دقیقهٔ UTC با پسوند Z.
    """
    stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return stamp.replace(second=0, microsecond=0).strftime("%Y-%m-%dT%H:%M:%SZ")


# بدون Spark خروجی مرجع را از رکوردها و دو فایل CSV می‌سازد.
def expected_rows(source: Path) -> dict:
    """هر سه ورودی بستهٔ رسمی را دوباره می‌خواند و خروجی مرجع می‌سازد.

    Args:
        source: پوشهٔ سه فایل مجموعه.

    Returns:
        دیکشنری ردیف‌های مرجع بر اساس شناسهٔ سلول و دقیقه.
    """
    with (source / "cell_inventory.csv").open("rt", encoding="utf-8", newline="") as stream:
        cells = {row["cell_id"]: row for row in csv.DictReader(stream)}
    with gzip.open(source / "telemetry_optional.csv.gz", "rt", encoding="utf-8", newline="") as stream:
        samples = {(row["cell_id"], utc_minute(row["event_ts"])): row for row in csv.DictReader(stream)}

    with gzip.open(source / "cdr.jsonl.gz", "rt", encoding="utf-8") as stream:
        counts = Counter(
            (row["cell_id"], utc_minute(row["end_ts"]), row["outcome"]) for row in map(json.loads, stream)
        )

    expected = {}
    for cell, window in sorted({(cell, stamp) for cell, stamp, _ in counts}):
        info = cells[cell]
        sample = samples.get((cell, window))
        result = {
            "cell_id": cell,
            "window_start": window,
            "completed_calls": counts[cell, window, "COMPLETED"],
            "dropped_calls": counts[cell, window, "DROPPED"],
            "failed_calls": counts[cell, window, "FAILED"],
            "region_id": info["region_id"],
            "technology": info["technology"],
            "capacity_mbps": int(info["capacity_mbps"]),
            "active": info["active"] == "true",
        }
        for field in ("latency_ms", "dl_mbps", "utilization_pct", "rsrp_dbm"):
            result[field] = int(sample[field]) if sample else None
        expected[cell, window] = result
    return expected


# همهٔ ردیف‌های Spark و وجود خروجی Parquet را کنترل می‌کند.
def main() -> None:
    """خروجی چندپارتِ Batch را با مجموعهٔ انتخابی مقایسه می‌کند."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_directory", type=Path)
    parser.add_argument("--dataset", choices=["dev", "standard"], default="dev")
    args = parser.parse_args()
    target = args.run_directory
    source = Path(__file__).resolve().parents[1] / "CDR-source" / args.dataset
    parts = sorted((target / "metrics-jsonl").glob("part-*.json"))
    parquet_parts = sorted((target / "metrics-parquet").glob("part-*.parquet"))
    if not parts or not parquet_parts:
        raise ValueError("Missing JSONL or Parquet output parts.")
    actual_rows = []
    for part in parts:
        with part.open("rt", encoding="utf-8") as stream:
            actual_rows.extend(map(json.loads, stream))
    for part in parquet_parts:
        with part.open("rb") as stream:
            if stream.read(4) != b"PAR1":
                raise ValueError(f"Invalid Parquet header: {part}.")
    actual = {(row["cell_id"], utc_minute(row["window_start"])): dict(
        row, window_start=utc_minute(row["window_start"])
    ) for row in actual_rows}
    if len(actual_rows) != len(actual) or actual != expected_rows(source):
        raise ValueError(f"Spark JSONL does not match independent {args.dataset} counts and enrichment.")
    print(f"VERIFIED: {len(actual)} rows match independent {args.dataset} counts, inventory and telemetry.")


if __name__ == "__main__":
    main()
