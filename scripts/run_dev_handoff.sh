#!/usr/bin/env bash
# میانبر سازگاری برای فرمان قبلی. پیاده‌سازی در پوشهٔ ماژول قرار دارد.
set -Eeuo pipefail
root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
if (( $# > 1 )); then
    printf 'Usage: %s [test|dev]\n' "$0" >&2
    exit 2
fi
case "${1:-test}" in
    test) exec bash "$root/spark-pipeline/run_handoff.sh" dev file ;;
    dev) exec bash "$root/spark-pipeline/run_handoff.sh" dev kafka ;;
    *) printf 'Usage: %s [test|dev]\n' "$0" >&2; exit 2 ;;
esac
