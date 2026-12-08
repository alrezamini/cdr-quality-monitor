# بازیابی Checkpoint و Replay مجزا را روی جریان ساختگی DEV بررسی می‌کند.
"""آزمون کنترل‌شدهٔ Restart و Replay با دو مقصد فایل پایدار."""

import json
import os
import shutil
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession
from pyspark.sql.streaming import StreamingQuery

from spark_cdr.config import load_settings
from spark_cdr.sources import read_references
from spark_cdr.streaming import start_queries


DATE = "2026-01-01"
TARGET = "CELL0003"
DELAY = "4 minutes"


# رویداد ساختگی هم‌شکل پیام CDR آماده می‌کند.
def call(event_id: str, clock: str, cell: str = TARGET, outcome: str = "COMPLETED", version: int = 1) -> dict:
    """یک تلاش تماس ساختگی را برای آزمایش کنترل‌شده می‌سازد.

    Args:
        event_id: شناسهٔ ثابت تست، تا تکرار آن قابل تشخیص باشد.
        clock: زمان پایان تماس در همان روز UTC.
        cell: شناسهٔ سلول.
        outcome: وضعیت تماس.
        version: نسخهٔ schema پیام.

    Returns:
        یک پیام CDR ساختگی و بدون اطلاعات شخصی.
    """
    return {
        "event_id": event_id,
        "subscriber_id": "TEST-SUB",
        "cell_id": cell,
        "start_ts": f"{DATE}T00:02:01Z",
        "end_ts": f"{DATE}T{clock}Z",
        "outcome": outcome,
        "schema_version": version,
    }


# به هر micro-batch آزمایشی یک فایل کامل و ترتیب بازپخش ثابت می‌دهد.
def stage_batch(inbox: Path, batch_id: int, events: list[dict]) -> None:
    """چند رویداد را در فایل موقت می‌نویسد و به ورودی Spark منتقل می‌کند.

    Args:
        inbox: پوشهٔ ورودی Query.
        batch_id: شمارهٔ مرحلهٔ ثابت تست.
        events: پیام‌های آن مرحله.
    """
    name = f"stage-{batch_id}.jsonl"
    temp = inbox.parent / name
    with temp.open("w", encoding="utf-8") as file:
        for index, event in enumerate(events, start=1):
            file.write(json.dumps({"line_number": batch_id * 100 + index, "raw": json.dumps(event)}) + "\n")
    modified = 1_767_225_600 + batch_id
    os.utime(temp, (modified, modified))
    temp.replace(inbox / name)


# ورودی محدود فایل را با شمارهٔ سطر برای تست Restart می‌سازد.
def file_input(spark: SparkSession, inbox: Path):
    """جریان فایل را با حداکثر یک فایل در هر micro-batch برمی‌گرداند.

    Args:
        spark: نشست Spark.
        inbox: پوشهٔ ورودی فایل‌های کنترل‌شده.

    Returns:
        DataFrame جریانی با line_number و raw.
    """
    return spark.readStream.schema("line_number LONG, raw STRING").option("maxFilesPerTrigger", 1).json(str(inbox))


# همهٔ batchهای آماده را به هر دو Query تحویل می‌دهد.
def drain(queries: tuple[StreamingQuery, StreamingQuery]) -> None:
    """صبر می‌کند Query آمار و Query ردها ورودی تا این لحظه را پردازش کنند.

    Args:
        queries: Queryهای آمار و Quarantine.
    """
    for query in queries:
        query.processAllAvailable()


# دو مقصد را بدون پاک کردن Checkpoint متوقف می‌کند.
def stop_queries(queries: tuple[StreamingQuery, StreamingQuery]) -> None:
    """Queryهای آزمایش را می‌بندد تا بتوان آن‌ها را با همان Checkpoint شروع کرد.

    Args:
        queries: Queryهای ساخته‌شده برای آزمایش.
    """
    for query in queries:
        query.stop()


# محتوای پایدار و کلیدهای خروجی هر دو مقصد را می‌خواند.
def read_outputs(spark: SparkSession, output: Path) -> tuple[list[dict], list[dict]]:
    """ردیف‌های محدود تست را بدون وابستگی به ترتیب فایل‌های Parquet برمی‌گرداند.

    Args:
        spark: نشست Spark.
        output: مسیر شامل پوشه‌های metrics و quarantine.

    Returns:
        زوج آمار مرتب‌شده و پیام‌های ردشده همراه دلیل.
    """
    metrics = spark.read.parquet(str(output / "metrics")).orderBy("cell_id", "window_start")
    bad = spark.read.parquet(str(output / "quarantine")).orderBy("line_number")
    return [json.loads(row) for row in metrics.toJSON().collect()], [row.asDict() for row in bad.collect()]


# Restart با Checkpoint قبلی و Replay با Checkpoint تازه را با یک ورودی مقایسه می‌کند.
def main() -> None:
    """آمار، ردها و برابری نتیجهٔ دو نوع اجرای مجدد را آزمایش می‌کند."""
    settings = load_settings()
    if settings.output_dir.exists():
        raise FileExistsError(f"Output directory already exists: {settings.output_dir}")
    spark = SparkSession.builder.appName("Spark CDR DEV restart and replay").getOrCreate()
    repeated = call("R1", "00:02:40")
    try:
        spark.sparkContext.setLogLevel("WARN")
        inventory, telemetry = read_references(spark, settings)
        restart_output = settings.output_dir / "restart"
        replay_output = settings.output_dir / "replay"
        with TemporaryDirectory(prefix="cdr-restart-") as directory:
            work = Path(directory)
            inbox = work / "input"
            inbox.mkdir()
            saved_checkpoint = work / "restart-checkpoint"
            args = (inventory, telemetry, DELAY)
            queries = start_queries(file_input(spark, inbox), saved_checkpoint, restart_output, *args)
            try:
                stage_batch(inbox, 1, [repeated, call("CLOCK1", "00:06:30", "CELL0001"),
                                       call("BAD_CELL", "00:02:35", "UNKNOWN")])
                drain(queries)
            finally:
                stop_queries(queries)

            queries = start_queries(file_input(spark, inbox), saved_checkpoint, restart_output, *args)
            try:
                drain(queries)
                restarted_input = [sum(batch["numInputRows"] for batch in query.recentProgress) for query in queries]
                if restarted_input != [0, 0]:
                    raise ValueError(f"Restart read old input again: {restarted_input}")

                stage_batch(inbox, 2, [repeated, call("R2", "00:02:50", outcome="DROPPED"),
                                       call("BAD_VERSION", "00:02:55", version=99)])
                drain(queries)
                stage_batch(inbox, 3, [call("CLOCK2", "00:07:10", "CELL0001")])
                drain(queries)
                stage_batch(inbox, 4, [call("TOO_LATE", "00:02:55", outcome="FAILED")])
                drain(queries)
                progress = [
                    operator for batch in queries[0].recentProgress
                    for operator in batch["stateOperators"]
                ]
            finally:
                stop_queries(queries)

            replay_input = work / "replay-input"
            replay_input.mkdir()
            fresh = start_queries(file_input(spark, replay_input), work / "replay-checkpoint", replay_output, *args)
            try:
                # همان فایل‌ها را یکی‌یکی بازپخش می‌کنیم تا مرز micro-batchها هم یکسان باشد.
                for batch in sorted(inbox.glob("stage-*.jsonl")):
                    staged = work / batch.name
                    shutil.copy2(batch, staged)
                    staged.replace(replay_input / batch.name)
                    drain(fresh)
            finally:
                stop_queries(fresh)

        restarted, rejected = read_outputs(spark, restart_output)
        replayed, replay_rejected = read_outputs(spark, replay_output)
        if len(restarted) != 1 or restarted != replayed or rejected != replay_rejected:
            raise ValueError(f"Restart and Replay differ: metrics={restarted} / {replayed}; "
                             f"quarantine counts={len(rejected)} / {len(replay_rejected)}.")
        target = restarted[0]
        if (
            target["cell_id"], target["window_start"], target["completed_calls"], target["dropped_calls"],
            target["failed_calls"], target["region_id"], target["latency_ms"],
        ) != (TARGET, f"{DATE}T00:02:00.000Z", 1, 1, 0, "R3", 54):
            raise ValueError(f"Unexpected target window or enrichment: {target}")
        reasons = {row["event_id"]: row["reasons"] for row in rejected}
        if len(rejected) != 2 or reasons != {
            "BAD_CELL": ["unknown_cell"], "BAD_VERSION": ["unsupported_schema_version"]
        }:
            raise ValueError(f"Unexpected Quarantine: {reasons}")

        dropped = sum(op["numRowsDroppedByWatermark"] for op in progress)
        duplicates = sum(op["customMetrics"].get("numDroppedDuplicateRows", 0) for op in progress)
        if dropped != 1 or duplicates != 1:
            raise ValueError(f"Expected one duplicate and one too-late row, found {duplicates}, {dropped}.")
        summary = {
            "watermark": DELAY,
            "restart_previous_inputs": restarted_input,
            "duplicate_rows_dropped": duplicates,
            "rows_dropped_by_watermark": dropped,
            "target_window": target,
            "quarantine_reasons": reasons,
            "replay_matches_restart": True,
        }
        (settings.output_dir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
        print("DEV streaming | Watermark: 4 minutes | Final window: CELL0003 @ 00:02 UTC")
        print("Restart | old input read again: 0 | duplicate dropped: 1 | too late: 1")
        print("Metrics | completed: 1 | dropped: 1 | failed: 0 | region: R3 | latency_ms: 54")
        print("Quarantine | unknown_cell: 1 | unsupported_schema_version: 1")
        print("VERIFIED: Restart and isolated Replay produced identical metrics and quarantine.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
