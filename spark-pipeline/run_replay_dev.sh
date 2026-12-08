#!/usr/bin/env bash
# آزمون Restart و Replay را با Spark موقت و ورودی ساختگی DEV اجرا می‌کند.
# روش اجرا: bash scripts/run_dev_replay.sh
# ورودی: رویدادهای کنترل‌شدهٔ dev_replay.py و دو مرجع ثابت DEV.
# خروجی: آمار و ردها در Parquet و گزارش مقایسه در reports/replay.
# کد خروج: ۰ برای موفقیت، ۲ برای آرگومان نامعتبر، یا کد غیرصفر خطای Docker و Spark.
set -Eeuo pipefail
source "$(dirname -- "${BASH_SOURCE[0]}")/runtime.sh"

if (( $# != 0 )); then
    printf 'Usage: %s\n' "$0" >&2
    exit 2
fi
load_profile dev
job_network=none
report_dir="$project_root/reports/replay"
mkdir -p -- "$report_dir"
run_id="$(date -u +%Y%m%dT%H%M%SZ)-replay-$$"
printf 'Output: reports/replay/%s\n' "$run_id"

run_spark_job /app/jobs/dev_replay.py --env CDR_SOURCE=file --env "CDR_OUTPUT_DIR=/output/$run_id" \
    --mount "type=bind,source=$report_dir,target=/output"
