#!/usr/bin/env bash
# میانبر سازگاری برای فرمان قبلی. پیاده‌سازی در پوشهٔ ماژول قرار دارد.
set -Eeuo pipefail
root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
if (( $# > 2 )); then
    printf 'Usage: %s [continuous|snapshot] [legacy-run-name]\n' "$0" >&2
    exit 2
fi
CDR_LEGACY_DEV_LAYOUT=1 exec bash "$root/spark-pipeline/run_stream.sh" "${1:-continuous}" dev "${2:-dev}"
