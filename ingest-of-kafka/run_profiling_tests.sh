#!/usr/bin/env bash
# این اسکریپت تمام تست‌های ابزار بررسی DEV را از ریشهٔ پروژه اجرا می‌کند.
# روش اجرا: bash scripts/testing/run_profiling_tests.sh
# ورودی: اجرای معمول به آرگومان نیاز ندارد. PYTHON می‌تواند مفسر را مشخص کند.
# خروجی: نام تست‌ها و نتیجهٔ آن‌ها در ترمینال ثبت می‌شود.
# کد خروج: ۰ برای موفقیت یا کد غیرصفر برای خطا یا شکست تست.
set -Eeuo pipefail

project_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd -- "$project_root"
export PYTHONPATH="$project_root/ingest-of-kafka${PYTHONPATH:+:$PYTHONPATH}"

python_executable="${PYTHON:-python}"
"$python_executable" -B -X utf8 -m unittest discover -s tests -p 'test_*.py' -v
