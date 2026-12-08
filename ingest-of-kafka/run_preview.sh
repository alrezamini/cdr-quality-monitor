#!/usr/bin/env bash
# پیش‌نمایش کوتاه Kafka را با تاپیک و شبکهٔ پروفایل انتخاب‌شده اجرا می‌کند.
# روش اجرا: bash ingest-of-kafka/run_preview.sh [dev|standard]
set -Eeuo pipefail
source "$(dirname -- "${BASH_SOURCE[0]}")/../spark-pipeline/runtime.sh"
if (( $# > 1 )); then
    printf 'Usage: %s [dev|standard]\n' "$0" >&2
    exit 2
fi
load_profile "${1:-dev}"
run_spark_job /app/kafka_preview.py \
    --mount "type=bind,source=$project_root/ingest-of-kafka/kafka_preview.py,target=/app/kafka_preview.py,readonly"
