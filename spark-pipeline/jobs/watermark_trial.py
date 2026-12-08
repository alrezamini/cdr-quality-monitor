# دو Watermark را با ترتیب ورود یکسان در Spark آزمایش و نتیجه را ثبت می‌کند.
"""آزمون محدود پنجره و دادهٔ دیررس با منبع فایل جریانی و خروجی Append."""

import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession, functions as F

from spark_cdr.event_time import count_event_minutes


DATE = "2026-01-01"
TARGET = "TEST_CELL"
PROBE = "CLOCK_CELL"
STAGES = (
    ("seed", [(TARGET, "00:00:10"), (PROBE, "00:04:30")]),
    ("late", [(TARGET, "00:00:45")]),
    ("advance", [(PROBE, "00:05:10")]),
    ("too_late", [(TARGET, "00:00:55")]),
)
# هر زوج، آمار نهایی پنجرهٔ هدف و تعداد ردیف حذف‌شده در همان مرحله است.
EXPECTED = {
    2: [(1, 0), (1, 1), (1, 0), (1, 1)],
    4: [(None, 0), (None, 0), (2, 0), (2, 1)],
}


# رویدادهای یک مرحله را یک‌جا وارد پوشهٔ ورودی Stream می‌کند.
def publish_batch(work: Path, index: int, events: list[tuple[str, str]]) -> None:
    """فایل کامل را به پوشهٔ ورودی منتقل می‌کند تا Spark فایل نیمه‌نوشته نخواند.

    Args:
        work: پوشهٔ موقت آزمایش که زیرپوشهٔ input دارد.
        index: شمارهٔ مرحلهٔ آزمایش.
        events: زوج شناسهٔ سلول و ساعت پایان UTC.
    """
    name = f"stage-{index}.jsonl"
    staged = work / name
    with staged.open("w", encoding="utf-8") as output:
        for cell, clock in events:
            output.write(json.dumps({"cell_id": cell, "end_ts": f"{DATE}T{clock}Z"}) + "\n")
    staged.replace(work / "input" / name)


# یک بار ترتیب ثابت پیام‌ها را با آستانهٔ مشخص و Checkpoint تازه اجرا می‌کند.
def run_trial(spark: SparkSession, work: Path, delay_minutes: int) -> list[dict]:
    """چهار مرحله را اجرا می‌کند و پیشرفت واقعی Spark را در هر مرحله می‌خواند.

    Args:
        spark: نشست Spark با منطقهٔ زمانی UTC.
        work: پوشهٔ موقت مستقل برای این آستانه.
        delay_minutes: مقدار Watermark به دقیقه.

    Returns:
        آمار هر مرحله شامل آمار نهایی، شمارش ردیف‌های حذف‌شده و State.
    """
    inbox = work / "input"
    inbox.mkdir(parents=True)
    stream = (
        spark.readStream.schema("cell_id STRING, end_ts TIMESTAMP")
        .option("maxFilesPerTrigger", 1)
        .json(str(inbox))
    )
    table = f"watermark_{delay_minutes}m"
    query = (
        count_event_minutes(stream, f"{delay_minutes} minutes")
        .writeStream.format("memory")
        .queryName(table)
        .outputMode("append")
        .option("checkpointLocation", str(work / "checkpoint"))
        .start()
    )
    result = []
    try:
        previous_batch = -1
        for index, (stage, events) in enumerate(STAGES):
            publish_batch(work, index, events)
            query.processAllAvailable()
            batches = [
                batch for batch in query.recentProgress
                if batch["batchId"] > previous_batch and batch["stateOperators"]
            ]
            input_rows = sum(batch["numInputRows"] for batch in batches)
            if input_rows != len(events):
                progress = [(b["batchId"], b["numInputRows"], len(b["stateOperators"]))
                            for b in query.recentProgress]
                raise ValueError(f"{delay_minutes}m {stage}: expected {len(events)} input rows, "
                                 f"found {input_rows}; recent progress={progress}.")
            previous_batch = batches[-1]["batchId"]
            state = batches[-1]["stateOperators"][0]
            target = (
                spark.table(table)
                .where((F.col("cell_id") == TARGET)
                       & (F.col("window.start") == F.lit(f"{DATE} 00:00:00").cast("timestamp")))
                .select("call_count")
                .collect()
            )
            if len(target) > 1:
                raise ValueError(f"{delay_minutes}m {stage}: duplicate finalized window.")
            result.append({
                "stage": stage,
                "watermark": batches[-1]["eventTime"]["watermark"],
                "final_calls": target[0].call_count if target else None,
                "watermark_dropped": sum(
                    op["numRowsDroppedByWatermark"]
                    for batch in batches for op in batch["stateOperators"]
                ),
                "state_rows": state["numRowsTotal"],
                "state_memory_bytes": state["memoryUsedBytes"],
            })
    finally:
        query.stop()
        spark.catalog.dropTempView(table)
    return result


# هر دو آزمایش را با جواب معلوم کنترل می‌کند و گزارش واقعی را ذخیره می‌کند.
def main() -> None:
    """رفتار پنجرهٔ آزمایشی را برای Watermarkهای دو و چهار دقیقه مقایسه می‌کند."""
    output = Path(os.environ["CDR_OUTPUT_DIR"])
    spark = SparkSession.builder.appName("Spark CDR DEV Watermark experiment").getOrCreate()
    try:
        spark.sparkContext.setLogLevel("WARN")
        results = {}
        with TemporaryDirectory(prefix="cdr-watermark-") as directory:
            work = Path(directory)
            for delay in EXPECTED:
                rows = run_trial(spark, work / str(delay), delay)
                actual = [(row["final_calls"], row["watermark_dropped"]) for row in rows]
                if actual != EXPECTED[delay]:
                    raise ValueError(f"{delay}m expected {EXPECTED[delay]} but got {actual}: {rows}")
                results[f"{delay}m"] = rows

        output.mkdir(parents=True, exist_ok=False)
        (output / "summary.json").write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
        print("DEV Watermark | Target window: [00:00:00, 00:01:00) UTC")
        print("Delay | Stage    | Watermark UTC            | Final calls | Dropped | State rows")
        for delay, rows in results.items():
            for row in rows:
                final = row["final_calls"] if row["final_calls"] is not None else "pending"
                print(
                    f"{delay:5} | {row['stage']:8} | {row['watermark']:24} | "
                    f"{final:11} | {row['watermark_dropped']:7} | {row['state_rows']:10}"
                )
        print("VERIFIED: 2m finalized with 1 call; 4m finalized with 2 calls.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
