#!/usr/bin/env bash
# میانبر سازگاری برای فرمان قبلی. پیاده‌سازی در پوشهٔ ماژول قرار دارد.
set -Eeuo pipefail
root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
exec bash "$root/spark-pipeline/run_replay_dev.sh" "$@"
