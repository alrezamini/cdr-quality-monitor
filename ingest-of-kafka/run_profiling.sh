#!/usr/bin/env bash
# این اسکریپت بررسی فایل DEV و نمونهٔ خطا را از هر پوشه‌ای اجرا می‌کند.
# روش اجرا: bash scripts/profiling/run_profiling.sh [all|dev|fixture] [output-directory]
# ورودی: نوع مجموعهٔ داده (پیش‌فرض all) و پوشهٔ خروجی (پیش‌فرض reports/profiling).
# محیط: PYTHON مسیر یا نام برنامهٔ Python است. مقدار پیش‌فرض python است.
# خروجی: گزارش‌ها در پوشهٔ مقصد ذخیره و نتیجهٔ پردازش در ترمینال ثبت می‌شود.
# کد خروج: ۰ برای موفقیت، ۲ برای آرگومان نامعتبر، یا کد غیرصفر خطای اجرا.
set -Eeuo pipefail

project_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd -- "$project_root"
export PYTHONPATH="$project_root/ingest-of-kafka${PYTHONPATH:+:$PYTHONPATH}"

dataset="${1:-all}"
output_dir="${2:-reports/profiling}"
python_executable="${PYTHON:-python}"

if (( $# > 2 )); then
    printf 'Usage: %s [all|dev|fixture] [output-directory]\n' "$0" >&2
    exit 2
fi

# ابزار Python را برای همان ورودی و مسیر خروجی انتخاب‌شده اجرا می‌کند.
# ورودی تابع: $1 نام مجموعهٔ dev یا fixture است. تابع از output_dir و python_executable استفاده می‌کند.
# خروجی تابع: گزارش همان مجموعه در مسیر خروجی نوشته می‌شود.
# کد خروج تابع: همان کد خروج فرمان Python برای آن مجموعه است.
run_profile() {
    "$python_executable" -B -X utf8 -m tools.profiling.cli "$1" --output-dir "$output_dir"
}

case "$dataset" in
    all)
        run_profile dev
        run_profile fixture
        ;;
    dev|fixture) run_profile "$dataset" ;;
    *)
        printf 'Usage: %s [all|dev|fixture] [output-directory]\n' "$0" >&2
        exit 2
        ;;
esac
