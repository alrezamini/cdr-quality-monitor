# رکوردهای CDR را با توابع داخلی Spark اعتبارسنجی و تکرارهای ورودی محدود را دسته‌بندی می‌کند.
"""اعتبارسنجی CDR و تشخیص تکرار با ترتیب قطعی در یک ورودی آزمایشی محدود."""

from pyspark.sql import Column, DataFrame, Window, functions as F


FIELDS = {
    "event_id": "STRING",
    "subscriber_id": "STRING",
    "cell_id": "STRING",
    "start_ts": "STRING",
    "end_ts": "STRING",
    "outcome": "STRING",
    "schema_version": "BIGINT",
}
UTC_TIMESTAMP = r"^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?(?:Z|\+00:00)$"


# زمان معتبر UTC را به Timestamp تبدیل می‌کند و مقدار نامعتبر را null می‌گذارد.
def parse_utc(value: Column) -> Column:
    """زمان UTC را با حداکثر شش رقم اعشار می‌خواند.

    Args:
        value: ستون رشتهٔ زمان شروع یا پایان.

    Returns:
        ستون Timestamp یا null برای قالب یا زمان نامعتبر.
    """
    return F.when(value.rlike(UTC_TIMESTAMP), F.try_to_timestamp(value))


# دلیل‌های رد شدن پیام را بدون تغییر payload خام به آن اضافه می‌کند.
def validate_records(lines: DataFrame, inventory: DataFrame) -> DataFrame:
    """JSON و هفت فیلد CDR را کنترل می‌کند و خطاهای هر سطر را برمی‌گرداند.

    Args:
        lines: جدول ورودی با line_number یکتا و raw.
        inventory: مرجع سلول با cell_id یکتا.

    Returns:
        جدول دارای payload، فیلدهای CDR و آرایهٔ evidence_reasons.
    """
    records = lines.withColumn("_payload", F.try_parse_json("raw"))
    parsed = {name: F.try_variant_get("_payload", "$." + name, "variant") for name in FIELDS}
    raw_types = {name: F.schema_of_variant(value) for name, value in parsed.items()}
    is_object = F.schema_of_variant("_payload").startswith("OBJECT<")
    values = {
        name: F.try_variant_get("_payload", "$." + name, kind) for name, kind in FIELDS.items()
    }
    cells = inventory.select(F.col("cell_id").alias("_known_cell"))
    records = records.withColumns(values)
    records = records.join(F.broadcast(cells), records.cell_id == cells._known_cell, "left")
    records = records.withColumns({
        "_start": parse_utc(F.col("start_ts")),
        "_end": parse_utc(F.col("end_ts")),
    })

    reason_columns = []
    for name, kind in FIELDS.items():
        value = parsed[name]
        reason_columns.append(
            F.when(value.isNull(), F.lit(f"missing_field:{name}"))
            .when(F.is_variant_null(value), F.lit(f"null_field:{name}"))
            .when(raw_types[name] != kind, F.lit(f"invalid_type:{name}"))
        )
    for name in ("event_id", "subscriber_id", "cell_id"):
        reason_columns.append(
            F.when((raw_types[name] == "STRING") & (F.length(F.trim(name)) == 0),
                   F.lit(f"empty_field:{name}"))
        )
    for name, stamp in (("start_ts", "_start"), ("end_ts", "_end")):
        reason_columns.append(
            F.when((raw_types[name] == "STRING") & F.col(stamp).isNull(),
                   F.lit(f"invalid_timestamp:{name}"))
        )
    reason_columns.extend([
        F.when((raw_types["cell_id"] == "STRING") & (F.length(F.trim("cell_id")) > 0)
               & F.col("_known_cell").isNull(), F.lit("unknown_cell")),
        F.when((raw_types["schema_version"] == "BIGINT") & (F.col("schema_version") != 1),
               F.lit("unsupported_schema_version")),
        F.when((raw_types["outcome"] == "STRING")
               & (~F.col("outcome").isin("COMPLETED", "DROPPED", "FAILED")),
               F.lit("invalid_outcome")),
        F.when((raw_types["start_ts"] == "STRING") & (raw_types["end_ts"] == "STRING")
               & (F.col("_start") > F.col("_end")), F.lit("start_after_end")),
        F.when(F.col("_end") > F.current_timestamp() + F.expr("INTERVAL 10 MINUTES"),
               F.lit("future_timestamp")),
    ])
    reasons = (
        F.when(F.col("_payload").isNull(), F.array(F.lit("malformed_json")))
        .when(~F.coalesce(is_object, F.lit(False)), F.array(F.lit("non_object_json")))
        .otherwise(F.array_sort(F.array_compact(F.array(*reason_columns))))
    )
    return records.withColumn("evidence_reasons", reasons)


# محتوای JSON را برای مقایسهٔ تکرارها با زمان UTC یکسان می‌کند.
def payload_key() -> Column:
    """کلید محتوا را با حفظ فیلدهای JSON و شکل یکنواخت زمان می‌سازد.

    Returns:
        رشتهٔ JSON قابل مقایسه، مستقل از ترتیب کلیدها و نگارش معادل UTC.
    """
    payload = F.try_variant_get("_payload", "$", "MAP<STRING,VARIANT>")
    # همهٔ فیلدهای غیرزمانی، حتی فیلدهای اضافی، برای مقایسه باقی می‌مانند.
    extras = F.map_filter(payload, lambda key, value: ~key.isin("start_ts", "end_ts"))
    normalized = F.try_parse_json(F.to_json(F.struct(
        F.col("_start").alias("start_ts"), F.col("_end").alias("end_ts"),
    ), {"timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX", "timeZone": "UTC"}))
    stamps = F.try_variant_get(normalized, "$", "MAP<STRING,VARIANT>")
    return F.to_json(F.to_variant_object(F.map_concat(extras, stamps)))


# اولین نسخهٔ معتبر را می‌پذیرد و تکرار یا تعارض را برای اجرای محدود علامت می‌زند.
def classify_records(lines: DataFrame, inventory: DataFrame) -> DataFrame:
    """هر سطر ورودی را به پذیرفته، تکراری، متعارض یا ردشده تقسیم می‌کند.

    Args:
        lines: هر سطر خام همراه شمارهٔ قطعی و یکتای سطر در ورودی محدود.
        inventory: مرجع معتبر دارای شناسهٔ سلول یکتا.

    Returns:
        DataFrame با شمارهٔ سطر، شناسهٔ رخداد، وضعیت، دلیل و دادهٔ خام.
    """
    records = validate_records(lines, inventory).withColumn("_payload_key", payload_key())
    valid = F.size("evidence_reasons") == 0
    candidate = F.when(valid, F.col("line_number"))
    first_event = F.min(candidate).over(Window.partitionBy("event_id"))
    first_variant = F.min(candidate).over(Window.partitionBy("event_id", "_payload_key"))
    status = (
        F.when(~valid, "rejected")
        .when(F.col("line_number") != first_variant, "duplicate")
        .when(F.col("line_number") != first_event, "conflict")
        .otherwise("accepted")
    )
    result = records.withColumn("status", status)
    return result.select(
        "line_number", "event_id", "status",
        F.when(F.col("status") == "conflict", F.array(F.lit("conflicting_event_id")))
         .otherwise(F.col("evidence_reasons")).alias("reasons"),
        "raw",
    )
