# تنظیمات مجموعه و اجرای Spark را از محیط و Manifest می‌خواند.
"""انتخاب منبع CDR، محدودهٔ خواندن و مسیرهای ثابت داده و خروجی."""

import json
import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    """مسیر ورودی و خروجی، تنظیم Kafka و محدودیت‌های اجرای Spark را نگه می‌دارد."""

    source: str
    expected_calls: int
    kafka_servers: str
    kafka_topic: str
    starting_offsets: str
    ending_offsets: str
    data_dir: Path
    output_dir: Path
    dataset: str
    watermark_delay: str
    max_offsets: int
    snapshot_timeout: int
    trigger_interval: str


# تنظیمات تزریق‌شده از فایل env را می‌خواند و مقادیر ضروری را بررسی می‌کند.
def load_settings() -> Settings:
    """متغیرهای محیطی اجرای Spark را به تنظیمات برنامه تبدیل می‌کند.

    Returns:
        تنظیمات منبع، آفست‌های Kafka، تعداد مورد انتظار و مسیرها.

    Raises:
        ValueError: اگر منبع، تعداد تماس یا تنظیم Kafka نامعتبر باشد.
    """
    source = os.environ.get("CDR_SOURCE", "file")
    dataset = os.environ["CDR_PROFILE"]
    data_dir = Path(os.environ["CDR_DATA_DIR"])
    manifest_count = int(json.loads((data_dir / "MANIFEST.json").read_text(encoding="utf-8"))["stats"]["primary_rows"])
    expected = int(os.environ.get("CDR_EXPECTED_CALLS") or manifest_count)
    max_offsets = int(os.environ["CDR_MAX_OFFSETS_PER_TRIGGER"])
    snapshot_timeout = int(os.environ["CDR_SNAPSHOT_TIMEOUT_SECONDS"])
    servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "").strip()
    topic = os.environ.get("KAFKA_TOPIC", "").strip()
    if source not in {"file", "kafka"} or min(expected, max_offsets, snapshot_timeout) < 1:
        raise ValueError("Invalid CDR source, expected count, offset limit or snapshot timeout.")
    if expected != manifest_count:
        raise ValueError(f"{dataset}: configured count {expected} disagrees with Manifest ({manifest_count}).")
    if source == "kafka" and (not servers or not topic):
        raise ValueError("Kafka source requires KAFKA_BOOTSTRAP_SERVERS and KAFKA_TOPIC.")
    return Settings(
        source=source,
        expected_calls=expected,
        kafka_servers=servers,
        kafka_topic=topic,
        starting_offsets=os.environ.get("KAFKA_STARTING_OFFSETS", "earliest"),
        ending_offsets=os.environ.get("KAFKA_ENDING_OFFSETS", "latest"),
        data_dir=data_dir,
        output_dir=Path(os.environ["CDR_OUTPUT_DIR"]),
        dataset=dataset,
        watermark_delay=os.environ["CDR_WATERMARK_DELAY"],
        max_offsets=max_offsets,
        snapshot_timeout=snapshot_timeout,
        trigger_interval=os.environ["CDR_TRIGGER_INTERVAL"],
    )
