#!/usr/bin/env bash
# مرجع Batch مجموعه را از فایل یا Kafka می‌سازد و هزینهٔ اجرا را ثبت می‌کند.
# روش اجرا: bash spark-pipeline/run_handoff.sh [dev|standard] [file|kafka]
set -Eeuo pipefail
source "$(dirname -- "${BASH_SOURCE[0]}")/runtime.sh"
mode="${2:-file}"
if (( $# > 2 )) || [[ "$mode" != file && "$mode" != kafka ]]; then
    printf 'Usage: %s [dev|standard] [file|kafka]\n' "$0" >&2
    exit 2
fi
load_profile "${1:-dev}"
if [[ "$mode" == file ]]; then job_network=none; fi
report_dir="$project_root/reports/handoff/$dataset"
run_id="$(date -u +%Y%m%dT%H%M%SZ)-$mode-$$"
mkdir -p -- "$report_dir"
printf 'Output: reports/handoff/%s/%s\n' "$dataset" "$run_id"
run_spark_job /app/jobs/handoff.py --env "CDR_SOURCE=$mode" --env "CDR_OUTPUT_DIR=/output/$run_id" \
    --mount "type=bind,source=$report_dir,target=/output"
