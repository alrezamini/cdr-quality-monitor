#!/usr/bin/env bash
# دو آستانهٔ Watermark را روی دادهٔ کنترل‌شده مقایسه می‌کند.
# روش اجرا: bash spark-pipeline/run_watermark.sh [dev|standard]
set -Eeuo pipefail
source "$(dirname -- "${BASH_SOURCE[0]}")/runtime.sh"
if (( $# > 1 )); then
    printf 'Usage: %s [dev|standard]\n' "$0" >&2
    exit 2
fi
load_profile "${1:-dev}"
job_network=none
report_dir="$project_root/reports/watermark/$dataset"
run_id="$(date -u +%Y%m%dT%H%M%SZ)-$$"
mkdir -p -- "$report_dir"
printf 'Output: reports/watermark/%s/%s\n' "$dataset" "$run_id"
run_spark_job /app/jobs/watermark_trial.py --env "CDR_OUTPUT_DIR=/output/$run_id" \
    --mount "type=bind,source=$report_dir,target=/output"
