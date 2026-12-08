#!/usr/bin/env bash
# مسیرها و تنظیمات محیط را از یک فایل پروفایل DEV یا Standard می‌خواند.
project_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
if [[ "${OSTYPE:-}" == msys* ]]; then
    project_root="$(cd -- "$project_root" && pwd -W)"
fi

# ورودی: کلید موجود در فایل env. خروجی: مقدار خام، بدون CR پایان خط ویندوز.
profile_value() {
    awk -v key="$1" 'index($0, key "=") == 1 {sub(/\r$/, ""); value=substr($0, length(key)+2)} END {print value}' "$profile_env"
}

# ورودی: نام مجموعه. خروجی: فایل env معتبر و مسیر واقعی دادهٔ همان مجموعه.
load_profile() {
    dataset="$1"
    case "$dataset" in
        dev|standard) ;;
        *) printf 'Choose dataset dev or standard, got: %s\n' "$dataset" >&2; return 2 ;;
    esac
    profile_env="${CDR_PROFILE_FILE:-$project_root/config/.env.$dataset}"
    if [[ ! -f "$profile_env" ]] || [[ "$(profile_value CDR_PROFILE)" != "$dataset" ]]; then
        printf 'Profile file must exist and declare CDR_PROFILE=%s: %s\n' "$dataset" "$profile_env" >&2
        return 2
    fi
    local data_path
    data_path="$(profile_value CDR_DATA_PATH)"
    if [[ -z "$data_path" ]]; then
        printf 'Set CDR_DATA_PATH in %s\n' "$profile_env" >&2
        return 2
    fi
    case "$data_path" in
        /*|[A-Za-z]:/*) data_dir="$data_path" ;;
        *) data_dir="$project_root/$data_path" ;;
    esac
    if [[ ! -d "$data_dir" ]] || [[ ! -f "$data_dir/MANIFEST.json" ]]; then
        printf 'CDR data directory or MANIFEST.json is missing: %s\n' "$data_dir" >&2
        return 2
    fi
}
