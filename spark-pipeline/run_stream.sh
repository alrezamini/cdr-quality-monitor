#!/usr/bin/env bash
# Spark Structured Streaming را از Kafka مجموعهٔ انتخابی تا جدول موجود ClickHouse اجرا می‌کند.
# روش اجرا: bash spark-pipeline/run_stream.sh [continuous|snapshot] [dev|standard] [run-name]
set -Eeuo pipefail
source "$(dirname -- "${BASH_SOURCE[0]}")/runtime.sh"

mode="${1:-continuous}"
run_name="${3:-default}"
if (( $# > 3 )) || [[ "$mode" != continuous && "$mode" != snapshot ]] || [[ ! "$run_name" =~ ^[a-zA-Z0-9][a-zA-Z0-9_-]*$ ]]; then
    printf 'Usage: %s [continuous|snapshot] [dev|standard] [run-name]\n' "$0" >&2
    exit 2
fi
load_profile "${2:-dev}"
clickhouse_env="${CLICKHOUSE_ENV_FILE:-$project_root/output-sink/.env.clickhouse.$dataset}"
if [[ ! -f "$clickhouse_env" ]]; then
    printf 'Set ClickHouse connection settings using output-sink/.env.clickhouse.example: %s\n' "$clickhouse_env" >&2
    exit 2
fi
report_dir="$project_root/reports/clickhouse/$dataset/$run_name"
checkpoint_dir="$project_root/checkpoints/clickhouse/$dataset/$run_name"
if [[ "$dataset" == dev && "${CDR_LEGACY_DEV_LAYOUT:-}" == 1 ]]; then
    # میانبر تاریخی DEV با همان Checkpoint قبلی ادامه می‌دهد.
    report_dir="$project_root/reports/clickhouse/$run_name"
    checkpoint_dir="$project_root/checkpoints/clickhouse/$run_name"
fi
mkdir -p -- "$report_dir" "$checkpoint_dir"

source "$project_root/spark-pipeline/spark-ui/docker-options.sh"
configure_spark_ui "$dataset-$run_name"
printf 'Kafka → Spark → ClickHouse | mode=%s | dataset=%s | run=%s\n' "$mode" "$dataset" "$run_name"
run_spark_job /app/jobs/stream.py \
    "${ui_docker_args[@]}" --env-file "$clickhouse_env" \
    --env "SPARK_LOCAL_IP=$spark_local_ip" --env CDR_SOURCE=kafka --env CDR_OUTPUT_DIR=/output \
    --env CDR_CHECKPOINT_DIR=/checkpoints --env "CDR_STREAM_MODE=$mode" \
    --mount "type=bind,source=$report_dir,target=/output" \
    --mount "type=bind,source=$checkpoint_dir,target=/checkpoints"
