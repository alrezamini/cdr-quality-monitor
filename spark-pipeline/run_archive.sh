#!/usr/bin/env bash
# محدودهٔ Kafka را فقط می‌خواند و خروجی Streaming را با Batch محلی تطبیق می‌دهد.
# روش اجرا: bash spark-pipeline/run_archive.sh [dev|standard]
set -Eeuo pipefail
source "$(dirname -- "${BASH_SOURCE[0]}")/runtime.sh"
if (( $# > 1 )); then
    printf 'Usage: %s [dev|standard]\n' "$0" >&2
    exit 2
fi
load_profile "${1:-dev}"
report_dir="$project_root/reports/kafka-stream/$dataset"
run_id="$(date -u +%Y%m%dT%H%M%SZ)-$$"
mkdir -p -- "$report_dir"
printf 'Output: reports/kafka-stream/%s/%s\n' "$dataset" "$run_id"

# فقط metadata خوانده می‌شود و آفست آغاز و پایان برای تطبیق ثبت می‌شود.
kafka_offsets=(docker exec "$(profile_value KAFKA_CONTAINER)" /opt/kafka/bin/kafka-get-offsets.sh
    --bootstrap-server "$(profile_value KAFKA_CONTAINER_BOOTSTRAP)" --topic "$(profile_value KAFKA_TOPIC)" --time)
start="$(MSYS2_ARG_CONV_EXCL='*' "${kafka_offsets[@]}" earliest)"
end="$(MSYS2_ARG_CONV_EXCL='*' "${kafka_offsets[@]}" latest)"
run_spark_job /app/jobs/reconcile.py --env CDR_SOURCE=kafka --env "CDR_OUTPUT_DIR=/output/$run_id" \
    --env "CDR_KAFKA_START=$start" --env "CDR_KAFKA_END=$end" \
    --mount "type=bind,source=$report_dir,target=/output"
