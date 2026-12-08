# این فایل Manifest، فهرست سلول‌ها و سطرهای فایل ورودی را می‌خواند.
"""این فایل Manifest، فهرست سلول‌ها و سطرهای فایل ورودی را می‌خواند."""

import csv
import gzip
import hashlib
import json
from pathlib import Path

DEV_ARTIFACTS = (
    "cdr.jsonl.gz",
    "cell_inventory.csv",
    "quality_fixture.jsonl",
    "telemetry_optional.csv.gz",
)


# هش SHA-256 فایل را با خواندن تکه‌های کوچک محاسبه می‌کند.
def sha256_file(path):
    """هش SHA-256 فایل را با خواندن تکه‌های کوچک محاسبه می‌کند.

    Args:
        path: مسیر فایلی که باید هش شود.

    Returns:
        رشتهٔ شانزده‌شانزدهیِ هش SHA-256 فایل.
    """
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


# هش چهار فایل DEV را با مقدارهای ثبت‌شده در Manifest مقایسه می‌کند.
def verify_dev_manifest(directory):
    """هش چهار فایل DEV را با مقدارهای ثبت‌شده در Manifest مقایسه می‌کند.

    Args:
        directory: مسیر پوشهٔ DEV شامل فایل‌های داده و Manifest.

    Returns:
        آمار، seed و هش‌های تأییدشدهٔ بسته.

    Raises:
        ValueError: اگر فهرست فایل‌ها یا هش آن‌ها با Manifest مطابق نباشد.
    """
    manifest = json.loads((directory / "MANIFEST.json").read_text(encoding="utf-8"))
    expected = manifest["sha256"]
    if set(expected) != set(DEV_ARTIFACTS):
        raise ValueError("DEV manifest must describe the four supplied artifacts")
    checksums = {}
    for filename in DEV_ARTIFACTS:
        actual = sha256_file(directory / filename)
        if actual != expected[filename]:
            raise ValueError(f"SHA-256 mismatch: {filename}")
        checksums[filename] = actual
    return {"stats": manifest["stats"], "seed": manifest["seed"], "sha256": checksums}


# شناسهٔ سلول‌ها را از CSV می‌خواند و شناسهٔ خالی یا تکراری را رد می‌کند.
def load_inventory(path):
    """شناسهٔ سلول‌ها را از CSV می‌خواند و شناسهٔ خالی یا تکراری را رد می‌کند.

    Args:
        path: مسیر فایل CSV فهرست سلول‌ها.

    Returns:
        مجموعهٔ شناسه‌های غیرتکراری سلول.

    Raises:
        ValueError: اگر قالب CSV یا شناسه‌های سلول نامعتبر باشند.
    """
    cells = set()
    with path.open(encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source)
        if not reader.fieldnames or reader.fieldnames.count("cell_id") != 1:
            raise ValueError("Inventory requires exactly one cell_id column")
        for row in reader:
            cell = row["cell_id"]
            if None in row or any(value is None for value in row.values()):
                raise ValueError(f"Invalid inventory row at line {reader.line_num}")
            if not cell or not cell.strip():
                raise ValueError(f"Empty cell_id at inventory line {reader.line_num}")
            if cell in cells:
                raise ValueError(f"Duplicate inventory cell_id: {cell}")
            cells.add(cell)
    if not cells:
        raise ValueError("Inventory contains no cells")
    return cells


# شماره و محتوای سطرها را با حفظ ترتیب فایل برمی‌گرداند.
def read_lines(path: Path):
    """شماره و محتوای سطرها را با حفظ ترتیب فایل برمی‌گرداند.

    Args:
        path: مسیر فایل JSONL فشرده یا عادی.

    Yields:
        زوج شمارهٔ سطر از یک و محتوای خام آن به‌صورت بایت.
    """
    opener = gzip.open if path.suffix == ".gz" else Path.open
    with opener(path, "rb") as source:
        yield from enumerate(source, start=1)
