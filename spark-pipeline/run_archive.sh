#!/usr/bin/env bash
# محدودهٔ Kafka را فقط می‌خواند و خروجی Streaming را با Batch محلی تطبیق می‌دهد.
# روش اجرا: bash spark-pipeline/run_archive.sh [dev|standard]
# Writes the reconciled windows to ClickHouse. Run it at the end of each replay.
# Env: CLICKHOUSE_ENV_FILE (default output-sink/.env.clickhouse.<dataset>).
#      CLICKHOUSE_NETWORK (default <CDR_COMPOSE_PROJECT>_demo; set it empty if ClickHouse is on the Kafka network).
set -Eeuo pipefail
source "$(dirname -- "${BASH_SOURCE[0]}")/runtime.sh"
if (( $# > 1 )); then
    printf 'Usage: %s [dev|standard]\n' "$0" >&2
    exit 2
fi
load_profile "${1:-dev}"
clickhouse_env="${CLICKHOUSE_ENV_FILE:-$project_root/output-sink/.env.clickhouse.$dataset}"
if [[ ! -f "$clickhouse_env" ]]; then
    printf 'Set ClickHouse connection settings using output-sink/.env.clickhouse.example: %s\n' "$clickhouse_env" >&2
    exit 2
fi
# The job joins the Kafka network (run_spark_job) and also the ClickHouse network.
clickhouse_network="${CLICKHOUSE_NETWORK-$(profile_value CDR_COMPOSE_PROJECT)_demo}"
network_args=()
if [[ -n "$clickhouse_network" && "$clickhouse_network" != "$(profile_value KAFKA_NETWORK)" ]]; then
    if ! docker network inspect "$clickhouse_network" >/dev/null 2>&1; then
        printf 'ClickHouse network not found: %s. Start the demo or set CLICKHOUSE_NETWORK.\n' "$clickhouse_network" >&2
        exit 2
    fi
    network_args=(--network "$clickhouse_network")
fi
report_dir="$project_root/reports/kafka-stream/$dataset"
run_id="$(date -u +%Y%m%dT%H%M%SZ)-$$"
mkdir -p -- "$report_dir"
printf 'Output: reports/kafka-stream/%s/%s\n' "$dataset" "$run_id"

# فقط metadata خوانده می‌شود و آفست آغاز و پایان برای تطبیق ثبت می‌شود.
kafka_offsets=(docker exec "$(profile_value KAFKA_CONTAINER)" /opt/kafka/bin/kafka-get-offsets.sh
    --bootstrap-server "$(profile_value KAFKA_CONTAINER_BOOTSTRAP)" --topic "$(profile_value KAFKA_TOPIC)" --time)
start="$(MSYS2_ARG_CONV_EXCL='*' "${kafka_offsets[@]}" earliest)"
end="$(MSYS2_ARG_CONV_EXCL='*' "${kafka_offsets[@]}" latest)"
run_spark_job /app/jobs/reconcile.py "${network_args[@]}" --env-file "$clickhouse_env" \
    --env CDR_SOURCE=kafka --env "CDR_OUTPUT_DIR=/output/$run_id" \
    --env "CDR_KAFKA_START=$start" --env "CDR_KAFKA_END=$end" \
    --mount "type=bind,source=$report_dir,target=/output"
