# اتصال و محدودهٔ خواندن Kafka را برای مجموعهٔ انتخاب‌شده آماده می‌کند.
"""خوانندهٔ مشترک Kafka و تبدیل آفست snapshot به قالب Spark."""

import os


# تنظیمات مشترک خواندن پیام‌های commit‌شدهٔ Kafka را به خواننده اعمال می‌کند.
def kafka_reader(reader, settings):
    """خوانندهٔ Batch یا Stream را برای Kafka تیم پیکربندی می‌کند.

    Args:
        reader: خوانندهٔ Spark از spark.read یا spark.readStream.
        settings: آدرس، تاپیک و آفست شروع.

    Returns:
        خوانندهٔ Kafka قبل از load.
    """
    return (
        reader.format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_servers)
        .option("subscribe", settings.kafka_topic)
        .option("kafka.isolation.level", "read_committed")
        .option("kafka.allow.auto.create.topics", "false")
        .option("startingOffsets", settings.starting_offsets)
        .option("failOnDataLoss", "true")
    )


# خروجی فقط‌خواندنی kafka-get-offsets را به نقشهٔ آفست Spark تبدیل می‌کند.
def snapshot_offsets(variable: str, topic: str) -> dict:
    """آفست پارتیشن‌های تاپیک را از متغیر محیط می‌خواند.

    Args:
        variable: نام متغیر شامل خروجی kafka-get-offsets.
        topic: نام تاپیک مجموعه.

    Returns:
        نقشهٔ تاپیک و پارتیشن با آفست دقیق برای Spark.
    """
    partitions = {}
    for line in os.environ[variable].splitlines():
        if line.startswith(topic + ":"):
            _, partition, offset = line.rsplit(":", 2)
            partitions[partition] = int(offset)
    if not partitions:
        raise ValueError(f"No snapshot offsets for {topic} in {variable}.")
    return {topic: partitions}
