# این فایل ابزار بررسی داده را از ترمینال اجرا می‌کند و گزارش می‌سازد.
"""این فایل ابزار بررسی داده را از ترمینال اجرا می‌کند و گزارش می‌سازد."""

import argparse
import logging
import time
import tracemalloc
from collections import Counter
from pathlib import Path

from .distribution import Distribution
from .duplicates import Duplicates
from .reader import load_inventory, read_lines, verify_dev_manifest
from .reporting import write_reports
from .temporal import Disorder, watermark_candidates
from .validation import Validation

ROOT = Path(__file__).resolve().parents[3]
SOURCE = ROOT / "CDR-source" / "dev"
STATUSES = ("accepted", "exact_duplicate", "conflict", "rejected")
FILES = {"dev": "cdr.jsonl.gz", "fixture": "quality_fixture.jsonl"}


# یک فایل را سطر به سطر می‌خواند و شمارش، خطاها و آمار زمانی را جمع می‌کند.
def profile(path, cells, include_line_details=False):
    """یک فایل را سطر به سطر می‌خواند و شمارش، خطاها و آمار زمانی را جمع می‌کند.

    Args:
        path: مسیر فایل JSONL تماس‌ها.
        cells: مجموعهٔ شناسه‌های معتبر سلول.
        include_line_details: در صورت فعال بودن، وضعیت تک‌تک سطرها را در گزارش ثبت می‌کند.

    Returns:
        گزارش شمارش‌ها، کیفیت داده، توزیع زمانی و گزینه‌های Watermark.
    """
    validation = Validation(cells)
    duplicates = Duplicates()
    input_order = Disorder()
    accepted_order = Disorder()
    distribution = Distribution(cells)
    statuses = Counter()
    line_details = []
    uncompressed = 0

    for line, raw in read_lines(path):
        uncompressed += len(raw)
        event, reasons = validation.inspect(raw)
        status = "rejected"
        if event is not None:
            input_order.add(event.end_ts, event.end_precision)
            status = duplicates.add(event, line)
            if status == "accepted":
                accepted_order.add(event.end_ts, event.end_precision)
                distribution.add(event)
        statuses[status] += 1
        if include_line_details:
            line_details.append({"line": line, "status": status, "reasons": reasons})

    result = {
        "input": {
            "file": path.name,
            "compression": "gzip" if path.suffix == ".gz" else "none",
            "file_bytes": path.stat().st_size,
            "uncompressed_bytes": uncompressed,
            "records": sum(statuses.values()),
            "inventory_cells": len(cells),
        },
        "counts": {status: statuses[status] for status in STATUSES},
        "validation": validation.report(),
        "duplicates": duplicates.report(),
        "event_time": {
            "before_dedup": input_order.report(),
            "after_dedup": accepted_order.report(),
        },
        "distribution": distribution.report(),
        "watermark_candidates": watermark_candidates(input_order, accepted_order),
    }
    if include_line_details:
        result["line_details"] = line_details
    return result


# زمان و حافظهٔ کار بررسی را در دو اجرای جدا اندازه می‌گیرد.
def measure(path, cells, include_line_details):
    """زمان و حافظهٔ کار بررسی را در دو اجرای جدا اندازه می‌گیرد.

    Args:
        path: مسیر فایل JSONL که باید بررسی شود.
        cells: مجموعهٔ شناسه‌های معتبر سلول.
        include_line_details: در صورت فعال بودن، وضعیت تک‌تک سطرها را در گزارش ثبت می‌کند.

    Returns:
        گزارش بررسی همراه زمان اجرا، زمان CPU و حافظهٔ اندازه‌گیری‌شده.

    Raises:
        ValueError: اگر نتیجه بین دو اجرای بررسی فرق کند.
    """
    wall_start, cpu_start = time.perf_counter(), time.process_time()
    result = profile(path, cells, include_line_details)
    wall_seconds = time.perf_counter() - wall_start
    cpu_seconds = time.process_time() - cpu_start

    tracemalloc.start()
    try:
        repeated = profile(path, cells, include_line_details)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    if repeated != result:
        raise ValueError(f"{path.name} changed between profiling passes")
    result["performance"] = {
        "wall_seconds": wall_seconds,
        "cpu_seconds": cpu_seconds,
        "records_per_second": result["input"]["records"] / wall_seconds if wall_seconds else None,
        "peak_python_traced_bytes": peak,
        "timing_scope": "file read, validation, aggregation and in-memory report; excludes manifest, inventory, and report writes",
        "memory_scope": "same profiling work measured in a separate tracemalloc pass; peak Python traced allocations",
    }
    return result


# ورودی DEV یا Fixture را انتخاب می‌کند، یکپارچگی را می‌سنجد و گزارش را ذخیره می‌کند.
def main():
    """ورودی DEV یا Fixture را انتخاب می‌کند، یکپارچگی را می‌سنجد و گزارش را ذخیره می‌کند.

    Returns:
        کد خروج ۰ برای موفقیت یا ۱ برای خطای اجرایی مدیریت‌شده.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dataset", choices=FILES, help="profile the CDR or the fixture independently")
    parser.add_argument("--output-dir", type=Path, default=ROOT / "reports" / "profiling")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")

    try:
        manifest = verify_dev_manifest(SOURCE)
        for filename, digest in manifest["sha256"].items():
            logging.info("SHA-256 PASS %s %s", filename, digest)
        cells = load_inventory(SOURCE / "cell_inventory.csv")
        if len(cells) != manifest["stats"]["cells"]:
            raise ValueError("Inventory cell count differs from DEV manifest")

        result = measure(SOURCE / FILES[args.dataset], cells, args.dataset == "fixture")
        expected = manifest["stats"]["primary_rows"] if args.dataset == "dev" else None
        found = result["input"]["records"]
        if expected is not None and found != expected:
            raise ValueError(f"DEV line count mismatch: expected {expected}, found {found}")

        result["dataset"] = args.dataset
        result["integrity"] = manifest
        result["integrity"]["expected_input_records"] = expected
        write_reports(args.output_dir, result)

        counts = result["counts"]
        logging.info(
            "%s records=%d accepted=%d exact_duplicate=%d conflict=%d rejected=%d",
            args.dataset, found, *(counts[status] for status in STATUSES)
        )
        logging.info(
            "%s wall=%.4fs cpu=%.4fs records_per_second=%.0f peak_python_traced_bytes=%d",
            args.dataset, result["performance"]["wall_seconds"], result["performance"]["cpu_seconds"],
            result["performance"]["records_per_second"], result["performance"]["peak_python_traced_bytes"],
        )
        logging.info("Reports written to %s", args.output_dir.resolve())
    except (OSError, ValueError, KeyError) as error:
        logging.error("%s", error)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
