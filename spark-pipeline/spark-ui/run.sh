#!/usr/bin/env bash
# اجرای پیوسته را با Spark UI فعال شروع می‌کند. مشخصات مقصد از محیط گرفته می‌شود.
# روش اجرا: bash spark-pipeline/spark-ui/run.sh [dev|standard] [run-name]
set -Eeuo pipefail
if (( $# > 2 )); then
    printf 'Usage: %s [dev|standard] [run-name]\n' "$0" >&2
    exit 2
fi
spark_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
source "$spark_dir/../config/profile.sh"
load_profile "${1:-dev}"
export CDR_SPARK_UI_PORT="${CDR_SPARK_UI_PORT:-$(profile_value CDR_SPARK_UI_DEFAULT_PORT)}"
exec bash "$spark_dir/run_stream.sh" continuous "$dataset" "${2:-default}"
