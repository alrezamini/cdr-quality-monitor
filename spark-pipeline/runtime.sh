#!/usr/bin/env bash
# تصویر مشترک Spark را آماده می‌کند و job را با منابع و دادهٔ پروفایل اجرا می‌کند.
source "$(dirname -- "${BASH_SOURCE[0]}")/../config/profile.sh"

# ورودی: تصویر اختیاری SPARK_IMAGE. خروجی: تصویر محلیِ دارای کانکتورهای Spark.
prepare_spark_image() {
    spark_image="${SPARK_IMAGE:-spark-cdr-runtime:4.2.1}"
    if ! docker image inspect "$spark_image" >/dev/null 2>&1; then
        docker build -f "$project_root/output-sink/demo/Dockerfile" -t "$spark_image" "$project_root"
    fi
}

# ورودی: مسیر job در کانتینر و سپس گزینه‌های Docker ویژهٔ همان اجرا.
# خروجی: stdout و کد خروج Spark. متغیر job_network فقط برای اجرای آفلاین قابل تغییر است.
run_spark_job() {
    local job="$1"
    shift
    prepare_spark_image
    MSYS2_ARG_CONV_EXCL='*' docker run --rm --pull=never \
        --network "${job_network:-${CDR_DOCKER_NETWORK:-$(profile_value KAFKA_NETWORK)}}" \
        --hostname localhost --env SPARK_LOCAL_IP=127.0.0.1 \
        --cpus "$(profile_value SPARK_CPUS)" --memory "$(profile_value SPARK_MEMORY_LIMIT)" \
        --env-file "$profile_env" --env CDR_DATA_DIR=/input --env PYTHONPATH=/app --env PYTHONDONTWRITEBYTECODE=1 \
        --mount "type=bind,source=$data_dir,target=/input,readonly" \
        --mount "type=bind,source=$project_root/spark-pipeline/jobs,target=/app/jobs,readonly" \
        --mount "type=bind,source=$project_root/spark-pipeline/spark_cdr,target=/app/spark_cdr,readonly" \
        --mount "type=bind,source=$project_root/ingest-of-kafka/kafka_ingest,target=/app/kafka_ingest,readonly" \
        --mount "type=bind,source=$project_root/output-sink/clickhouse_sink,target=/app/clickhouse_sink,readonly" \
        "$@" --entrypoint /opt/spark/bin/spark-submit "$spark_image" \
        --master "$(profile_value SPARK_MASTER)" --driver-memory "$(profile_value SPARK_DRIVER_MEMORY)" \
        --conf spark.driver.host=127.0.0.1 --conf spark.driver.bindAddress=127.0.0.1 \
        --conf "spark.ui.enabled=${ui_enabled:-false}" --conf spark.ui.port=4040 \
        --conf spark.ui.killEnabled=false --conf spark.ui.showConsoleProgress=false \
        --conf spark.sql.session.timeZone=UTC --conf "spark.sql.shuffle.partitions=$(profile_value SPARK_SHUFFLE_PARTITIONS)" "$job"
}
