#!/usr/bin/env bash
# Checks the demo ClickHouse table (read with FINAL) after the stream or after reconcile.
# Usage: bash scripts/check_clickhouse_final.sh [dev|standard] [stream|reconciled] [handoff-run-dir]
#   stream      expected state after the stream, before reconcile (dev only).
#   reconciled  expected state after spark-pipeline/run_archive.sh.
#   handoff-run-dir  optional output of spark-pipeline/run_handoff.sh <dataset> file;
#                    every row must then be equal to the ClickHouse row.
# Exit code: 0 if all checks pass, 1 if a check fails, 2 for bad usage.
set -Eeuo pipefail
root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd -- "$root"

dataset="${1:-dev}"
stage="${2:-reconciled}"
handoff="${3:-}"
case "$dataset:$stage" in
    dev:stream)
        windows=300; calls=7500; alerts="" ;;
    dev:reconciled)
        windows=400; calls=10000
        alerts=$'CELL0002\t00:05\nCELL0002\t00:06\nCELL0002\t00:07\nCELL0002\t00:08\nCELL0004\t00:15\nCELL0004\t00:16\nCELL0004\t00:17\nCELL0004\t00:18' ;;
    standard:reconciled)
        windows=20000; calls=1000000
        alerts=$'CELL0002\t00:25\nCELL0002\t00:26\nCELL0002\t00:27\nCELL0002\t00:28\nCELL0004\t01:15\nCELL0004\t01:16\nCELL0004\t01:17\nCELL0004\t01:18' ;;
    *)
        printf 'Usage: %s [dev|standard] [stream|reconciled] [handoff-run-dir]\n' "$0" >&2
        printf 'The stream stage has expected values for dev only.\n' >&2
        exit 2 ;;
esac

compose=(docker compose --env-file "config/.env.$dataset" --env-file output-sink/demo/.env.demo
         -f output-sink/demo/compose.yaml)
# Runs the SQL from stdin in the demo ClickHouse container and prints TSV.
ch() {
    "${compose[@]}" exec -T clickhouse bash -c \
        'clickhouse-client --user cdr_demo_writer --password "$DEMO_WRITER_PASSWORD" --format TSV'
}

failed=0
check() {
    local name="$1" expected="$2" actual="$3"
    if [[ "$actual" == "$expected" ]]; then
        printf 'PASS  %s\n' "$name"
    else
        printf 'FAIL  %s\n  expected: %s\n  actual:   %s\n' "$name" "${expected//$'\n'/ | }" "${actual//$'\n'/ | }"
        failed=1
    fi
}

printf 'ClickHouse check | dataset=%s | stage=%s\n' "$dataset" "$stage"

totals="$(ch <<'SQL'
SELECT count(), sum(completed_calls + dropped_calls + failed_calls) FROM default.cdr_metrics_final
SQL
)"
check "windows and calls (FINAL)" "$windows"$'\t'"$calls" "$totals"

actual_alerts="$(ch <<'SQL'
SELECT cell_id, formatDateTime(window_start, '%H:%i') FROM default.cdr_alert_windows ORDER BY cell_id, window_start
SQL
)"
if [[ "$stage" == reconciled ]]; then
    check "alert windows (cdr_alert_windows)" "$alerts" "$actual_alerts"
    stream_rows="$(ch <<'SQL'
SELECT countIf(source != 'batch') FROM default.cdr_metrics_final
SQL
)"
    check "every final row comes from reconcile" "0" "$stream_rows"
else
    printf 'INFO  alert windows: %s\n' "${actual_alerts//$'\n'/ | }"
fi

# Information for the late-record test: the CELL0002 00:06 window.
late="$(ch <<'SQL'
SELECT completed_calls, dropped_calls, failed_calls, source, version
FROM default.cdr_metrics_final
WHERE cell_id = 'CELL0002' AND formatDateTime(window_start, '%H:%i') = '00:06'
ORDER BY window_start
SQL
)"
printf 'INFO  CELL0002 00:06 (completed, dropped, failed, source, version): %s\n' "${late//$'\n'/ | }"

if [[ -n "$handoff" ]]; then
    [[ -d "$handoff/metrics-jsonl" ]] && handoff="$handoff/metrics-jsonl"
    if [[ ! -d "$handoff" ]]; then
        printf 'Handoff directory not found: %s\n' "$handoff" >&2
        exit 2
    fi
    rows_file="$(mktemp)"
    trap 'rm -f -- "$rows_file"' EXIT
    ch > "$rows_file" <<'SQL'
SELECT cell_id, toString(window_start), completed_calls, dropped_calls, failed_calls, region_id,
       technology, capacity_mbps, active, latency_ms, dl_mbps, utilization_pct, rsrp_dbm
FROM default.cdr_metrics_final
SQL
    if python3 -I - "$handoff" "$rows_file" <<'PY'
import json
import sys
from pathlib import Path

COLUMNS = ("cell_id", "window_start", "completed_calls", "dropped_calls", "failed_calls", "region_id",
           "technology", "capacity_mbps", "active", "latency_ms", "dl_mbps", "utilization_pct", "rsrp_dbm")


def cell(name, value):
    if value is None:
        return "\\N"
    if isinstance(value, bool):
        return "true" if value else "false"
    if name == "window_start":
        return value[:19].replace("T", " ")
    return str(value)


handoff = set()
for part in sorted(Path(sys.argv[1]).glob("part-*.json")):
    for line in part.read_text(encoding="utf-8").splitlines():
        if line.strip():
            row = json.loads(line)
            handoff.add("\t".join(cell(name, row.get(name)) for name in COLUMNS))
clickhouse = set(Path(sys.argv[2]).read_text(encoding="utf-8").splitlines())
only_handoff = sorted(handoff - clickhouse)
only_clickhouse = sorted(clickhouse - handoff)
print(f"INFO  handoff rows: {len(handoff)}, ClickHouse rows: {len(clickhouse)}")
for label, rows in (("only in handoff", only_handoff), ("only in ClickHouse", only_clickhouse)):
    for row in rows[:5]:
        print(f"  {label}: {row}")
sys.exit(1 if only_handoff or only_clickhouse or not handoff else 0)
PY
    then
        printf 'PASS  every row equals the handoff output\n'
    else
        printf 'FAIL  rows differ from the handoff output\n'
        failed=1
    fi
fi

if (( failed )); then
    printf 'RESULT: FAILED\n'
    exit 1
fi
printf 'RESULT: PASSED\n'
