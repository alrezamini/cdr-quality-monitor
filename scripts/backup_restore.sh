#!/usr/bin/env bash
# Backs up the ClickHouse metrics table to a file outside the container, restores that file to a
# separate table and compares both. The original table is only read.
# Usage: bash scripts/backup_restore.sh [dev|standard]
# Evidence and backup file: reports/evidence/<time>-backup-restore/
# Exit code: 0 if the restored data is identical, 1 if not, 2 if ClickHouse is not running.
# Real recovery: copy the file back like below, then
#   RESTORE TABLE default.cdr_metrics_demo FROM File('<name>.zip')
set -Eeuo pipefail
source "$(dirname -- "${BASH_SOURCE[0]}")/../config/profile.sh"
load_profile "${1:-standard}"
cd -- "$project_root"
container="$(profile_value CDR_COMPOSE_PROJECT)-clickhouse-1"
if [[ "$(docker inspect -f '{{.State.Running}}' "$container" 2>/dev/null)" != true ]]; then
    printf 'ClickHouse is not running: %s\n' "$container" >&2
    exit 2
fi
stamp="$(date -u +%Y%m%dT%H%M%SZ)"
run="reports/evidence/$stamp-backup-restore"
name="cdr-metrics-$dataset-$stamp.zip"
inside="/var/lib/clickhouse/backups/$name"
source_table=default.cdr_metrics_demo
restored_table=default.cdr_metrics_restore_test
mkdir -p -- "$run"
exec > >(tee "$run/backup-restore.log") 2>&1

ch() {
    docker exec "$container" bash -c \
        'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --query "$1"' _ "$1"
}
# Windows, calls, and a hash over every column of every final row.
# toString(tuple(*)) keeps NULL columns; cityHash64(*) would be NULL for the whole row.
fingerprint() {
    ch "SELECT count(), sum(completed_calls + dropped_calls + failed_calls), sum(cityHash64(toString(tuple(*)))) FROM $1 FINAL"
}
cleanup() {
    ch "DROP TABLE IF EXISTS $restored_table" || true
    docker exec "$container" rm -f "$inside" || true
}
trap cleanup EXIT

before="$(fingerprint "$source_table")"
printf 'Source   (windows, calls, hash): %s\n' "$before"
if [[ "${before%%$'\t'*}" == 0 ]]; then printf 'FAIL  the source table is empty\n'; exit 1; fi

start=$SECONDS
ch "BACKUP TABLE $source_table TO File('$name')"
docker cp -q "$container:$inside" "$run/$name"
docker exec "$container" rm -f "$inside"
printf 'Backup file: %s (%s bytes, %s s)\n' "$run/$name" "$(wc -c < "$run/$name")" "$((SECONDS - start))"
(cd -- "$run" && sha256sum "$name" | tee "$name.sha256")

# Restore only from the copy that was kept outside the container.
start=$SECONDS
(cd -- "$run" && sha256sum -c "$name.sha256")
docker cp -q "$run/$name" "$container:$inside"
docker exec "$container" chown clickhouse:clickhouse "$inside"
ch "DROP TABLE IF EXISTS $restored_table"
ch "RESTORE TABLE $source_table AS $restored_table FROM File('$name')"
after="$(fingerprint "$restored_table")"
printf 'Restored (windows, calls, hash): %s (%s s)\n' "$after" "$((SECONDS - start))"

if [[ "$before" == "$after" ]]; then
    printf 'PASS  the restored table is identical to the source\nRESULT: PASSED\n'
else
    printf 'FAIL  the restored table differs from the source\nRESULT: FAILED\n'
    exit 1
fi
