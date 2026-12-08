#!/usr/bin/env bash
# تنظیمات داشبورد را برای اجراکنندهٔ مستقیم Spark آماده می‌کند.

# ورودی: $1 نام پروفایل و CDR_SPARK_UI_PORT اختیاری. خروجی: آرگومان‌های Docker و تنظیمات Spark UI.
configure_spark_ui() {
    local profile="$1" ui_port="${CDR_SPARK_UI_PORT:-}"
    ui_enabled=false
    ui_docker_args=()
    spark_local_ip=127.0.0.1
    if [[ -z "$ui_port" ]]; then
        return
    fi
    if [[ ! "$ui_port" =~ ^[1-9][0-9]{0,4}$ ]] || (( ui_port > 65535 )); then
        printf 'CDR_SPARK_UI_PORT must be a port number between 1 and 65535.\n' >&2
        return 2
    fi
    ui_enabled=true
    spark_local_ip=0.0.0.0
    ui_docker_args=(--name "spark-cdr-$profile" --publish "127.0.0.1:$ui_port:4040")
    printf 'Spark UI: http://127.0.0.1:%s/\n' "$ui_port"
}
