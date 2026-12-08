#!/usr/bin/env bash
# Fixture رسمی مجموعه یا نمونه‌های مرزی ثابت را در Spark بدون شبکه اجرا می‌کند.
# روش اجرا: bash spark-pipeline/run_quality.sh [fixture|checks] [dev|standard]
set -Eeuo pipefail
source "$(dirname -- "${BASH_SOURCE[0]}")/runtime.sh"
mode="${1:-fixture}"
if (( $# > 2 )) || [[ "$mode" != fixture && "$mode" != checks ]]; then
    printf 'Usage: %s [fixture|checks] [dev|standard]\n' "$0" >&2
    exit 2
fi
load_profile "${2:-dev}"
job_network=none
if [[ "$mode" == checks ]]; then
    run_spark_job /app/quality_cases.py --mount "type=bind,source=$project_root/tests/spark_quality_cases.py,target=/app/quality_cases.py,readonly"
else
    report_dir="$project_root/reports/quality/$dataset"
    run_id="$(date -u +%Y%m%dT%H%M%SZ)-fixture-$$"
    mkdir -p -- "$report_dir"
    printf 'Output: reports/quality/%s/%s\n' "$dataset" "$run_id"
    run_spark_job /app/jobs/quality_fixture.py --env "CDR_OUTPUT_DIR=/output/$run_id" \
        --mount "type=bind,source=$report_dir,target=/output"
fi
