#!/usr/bin/env bash
# نمونهٔ شمارش رکوردها را با PySpark محلی روی فایل مجموعه اجرا می‌کند.
# روش اجرا: bash spark-pipeline/run_file.sh [dev|standard]
set -Eeuo pipefail
source "$(dirname -- "${BASH_SOURCE[0]}")/../config/profile.sh"
if (( $# > 1 )); then
    printf 'Usage: %s [dev|standard]\n' "$0" >&2
    exit 2
fi
load_profile "${1:-dev}"
cd -- "$project_root"
python_executable="${PYTHON:-python}"
export PYSPARK_DRIVER_PYTHON="${PYSPARK_DRIVER_PYTHON:-$python_executable}"
export CDR_DATA_DIR="$data_dir" CDR_PROFILE="$dataset" SPARK_MASTER="$(profile_value SPARK_MASTER)"
"$python_executable" -B -X utf8 spark-pipeline/jobs/main.py
