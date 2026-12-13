#!/usr/bin/env bash
# CI smoke test: starts ClickHouse and the API in a separate Compose project, inserts four windows
# and checks that /alerts returns exactly the two that follow the alert rule.
# Needs the image cdr-api:0.1.0. Everything it starts is removed at the end.
set -Eeuo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

export CDR_COMPOSE_PROJECT=cdr-ci DEMO_CLICKHOUSE_PORT=18223 DEMO_API_PORT=18200
# Throwaway passwords for this run only.
for name in ADMIN WRITER READER GRAFANA; do
    export "DEMO_${name}_PASSWORD=$(python3 -c 'import secrets; print(secrets.token_hex(16))')"
done
compose=(docker compose -f output-sink/demo/compose.yaml)
finish() {
    code=$?
    if (( code )); then "${compose[@]}" logs --tail=50 clickhouse api || true; fi
    "${compose[@]}" down -v >/dev/null 2>&1 || true
    exit "$code"
}
trap finish EXIT

"${compose[@]}" config --quiet
"${compose[@]}" up -d --wait --no-build clickhouse api
api="http://127.0.0.1:$DEMO_API_PORT"
curl -fsS "$api/health"; echo

# CELL0001: two adjacent hot minutes. CELL0003: one hot minute. CELL0005: normal.
"${compose[@]}" exec -T clickhouse bash -c \
    'clickhouse-client --user cdr_demo_writer --password "$DEMO_WRITER_PASSWORD"' <<'SQL'
INSERT INTO default.cdr_metrics_demo
    (cell_id, window_start, completed_calls, dropped_calls, failed_calls, region_id, technology, capacity_mbps, active, source, version)
VALUES
    ('CELL0001', '2026-01-01 00:00:00', 10, 10, 0, 'R1', '4G', 100, true, 'stream', 1),
    ('CELL0001', '2026-01-01 00:01:00', 10, 10, 0, 'R1', '4G', 100, true, 'stream', 1),
    ('CELL0003', '2026-01-01 00:00:00', 10, 10, 0, 'R3', '4G', 100, true, 'stream', 1),
    ('CELL0005', '2026-01-01 00:00:00', 20, 0, 0, 'R1', '5G', 100, true, 'stream', 1);
SQL
curl -fsS "$api/alerts" | python3 -c '
import json, sys
rows = json.load(sys.stdin)["rows"]
found = [(row["cell_id"], row["window_start"][11:16]) for row in rows]
print("alerts:", found)
sys.exit(sorted(found) != [("CELL0001", "00:00"), ("CELL0001", "00:01")])'
echo "PASS  API health and alert rule"
