#!/usr/bin/env bash
# میانبر سازگاری برای فرمان قبلی. پیاده‌سازی در پوشهٔ ماژول قرار دارد.
set -Eeuo pipefail
root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)"
exec bash "$root/ingest-of-kafka/run_profiling_tests.sh" "$@"
