#!/usr/bin/env bash
# End-to-end test steps. Airflow runs one step per task; each step also works from a shell.
# Usage: [E2E_DATASET=dev|standard] [E2E_RATE=100] bash orchestration/steps.sh <step>
# Steps, in order:
#   begin         Replay rule: new ClickHouse and Spark state, new topic, then start the stack.
#                 DELETES the ClickHouse data of the selected profile.
#   produce       send the file at E2E_RATE records/s; resume after a crash.
#   faults        during produce: kill Spark (25%), stop ClickHouse 90 s (50%), kill the producer (75%).
#   stream_check  wait for zero lag, then compare the stream totals.
#   resend        send the whole file again; the stream totals must not change.
#   reconcile     batch reconcile, then compare every row with the file-based reference.
#   late          one late and one future record, reconcile again: exactly one more call.
#   summary       write summary.md; fails if any check failed.
#   snapshot [label]  dashboard PNG, API JSON and counters. Exit code 99 if no run is active.
# Evidence: reports/evidence/<run-id>/
set -Eeuo pipefail
source "$(dirname -- "${BASH_SOURCE[0]}")/../config/profile.sh"
cd -- "$project_root"
step="${1:?step name is required}"
evidence="$project_root/reports/evidence"
current="$evidence/.current"

if [[ "$step" == begin ]]; then
    dataset="${E2E_DATASET:-dev}"
    run_id="$(date -u +%Y%m%dT%H%M%SZ)-$dataset"
else
    if [[ ! -f "$current" ]]; then
        printf 'No active run. Start with: begin\n'
        if [[ "$step" == snapshot ]]; then exit 99; fi
        exit 1
    fi
    read -r dataset run_id < "$current"
fi
load_profile "$dataset"
run="$evidence/$run_id"
work="$project_root/reports/e2e-work/$dataset"
checkpoint="$work/checkpoints/producer.json"
topic="$(profile_value KAFKA_TOPIC)"
kafka="$(profile_value KAFKA_CONTAINER)"
network="$(profile_value KAFKA_NETWORK)"
stack="$(profile_value CDR_COMPOSE_PROJECT)"
file_calls="$(profile_value CDR_EXPECTED_CALLS)"
producer_name="cdr-e2e-producer"
# view_to: end of the dashboard range in epoch ms. Grafana reads an ISO time without milliseconds as 1970.
case "$dataset" in
    dev) rate="${E2E_RATE:-20}"; fast=1000; view_to=1767226800000 ;;
    standard) rate="${E2E_RATE:-100}"; fast=10000; view_to=1767231600000 ;;
esac
compose=(docker compose --env-file "config/.env.$dataset" --env-file output-sink/demo/.env.demo
         -f output-sink/demo/compose.yaml --profile "${E2E_PROFILE:-evidence}")

# ---------- helpers ----------
log() { printf '%s  %s\n' "$(date -u +%H:%M:%S)" "$*"; }
record() {
    log "$1  $2"
    printf '%s\t%s\t%s\t%s\n' "$(date -u +%FT%TZ)" "$step" "$1" "$2" >> "$run/results.tsv"
}
failed=0
pass() { record PASS "$1"; }
fail() { record FAIL "$1"; failed=1; }
expect() { if [[ "$2" == "$3" ]]; then pass "$1: $3"; else fail "$1: expected $2, got $3"; fi; }
# wait_for <seconds> <command...>: retry every 5 s until the command succeeds.
wait_for() {
    local deadline=$((SECONDS + $1)); shift
    until "$@"; do
        (( SECONDS < deadline )) || return 1
        sleep 5
    done
}
container() { docker ps -aq --filter "label=com.docker.compose.project=$stack" --filter "label=com.docker.compose.service=$1"; }
ch() {
    docker exec -i "$(container clickhouse)" bash -c \
        'clickhouse-client --user cdr_demo_writer --password "$DEMO_WRITER_PASSWORD" --format TSV' <<< "$1"
}
totals() { ch "SELECT count(), sum(completed_calls + dropped_calls + failed_calls) FROM default.cdr_metrics_final" | tr '\t' '/'; }
late_window() { ch "SELECT sum(dropped_calls) FROM default.cdr_metrics_final WHERE cell_id = 'CELL0002' AND window_start = '2026-01-01 00:06:00'"; }
kafka_topics() { docker exec "$kafka" /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 "$@"; }
kafka_end() {
    docker exec "$kafka" /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic "$topic" --time latest |
        awk -F: '{sum += $3} END {print sum + 0}'
}
# Sum of the Kafka offsets in the last micro-batch that Spark has committed.
spark_end() {
    docker exec "$(container spark)" bash -c '
        cd /demo-state/checkpoints/metrics && last=$(ls commits | sort -n | tail -1) && tail -1 "offsets/$last"' |
        python3 -I -c 'import json, sys; print(sum(sum(p.values()) for p in json.load(sys.stdin).values()))'
}
drained() {
    local end done_
    end="$(kafka_end)" && done_="$(spark_end 2>/dev/null)" || return 1
    [[ "$end" == "$done_" ]]
}
sent_pct() {
    python3 -I - "$checkpoint" "$work/cdr.jsonl" <<'PY'
import json, os, sys
try:
    offset = json.load(open(sys.argv[1]))["offset"]
except FileNotFoundError:
    offset = 0
print(100 * offset // os.path.getsize(sys.argv[2]))
PY
}
sent_at_least() { (( $(sent_pct) >= $1 )); }
restarts() { docker inspect -f '{{.RestartCount}}' "$(container spark)"; }
spark_restarted() { (( $(restarts) > $1 )) && [[ "$(docker inspect -f '{{.State.Health.Status}}' "$(container spark)")" == healthy ]]; }
totals_are() { [[ "$(totals 2>/dev/null)" == "$1" ]]; }
totals_not() { local now; now="$(totals 2>/dev/null)" && [[ -n "$now" && "$now" != "$1" ]]; }
# The last 5 event-time minutes stay open behind the 4-minute watermark until reconcile.
stream_totals() { if [[ "$dataset" == dev ]]; then echo 300/7500; else echo 19000/950000; fi; }
final_windows() { if [[ "$dataset" == dev ]]; then echo 400; else echo 20000; fi; }

# send_file <rate>: run the team's producer until the whole file is sent, resuming after a crash.
send_file() {
    local attempt
    docker rm -f "$producer_name" >/dev/null 2>&1 || true
    for attempt in 1 2 3 4 5; do
        log "producer attempt $attempt, rate $1/s, $(sent_pct)% already sent"
        if docker run --rm --pull=never --name "$producer_name" --network "$network" \
            -e INPUT_FILE=datasets/cdr.jsonl -e CHECKPOINT_FILE=checkpoints/producer.json \
            -e RATE="$1" -e BATCH_SIZE="$1" -e BOOTSTRAP_SERVERS=kafka:9092 -e TOPIC="$topic" \
            -e TRANSACTIONAL_ID="cdr-producer-e2e-$dataset" \
            -v "$work:/app/datasets:ro" -v "$work/checkpoints:/app/checkpoints" \
            "${PRODUCER_IMAGE:-cdr-quality-monitor-producer}"; then
            return 0
        fi
        log "producer stopped, resuming from its checkpoint"
        sleep 5
    done
    return 1
}

# Saves evidence. A missing service is recorded in the files, never as a test failure.
snapshot() {
    local label="$1" dir api grafana_password
    dir="$run/snapshots/$(date -u +%Y%m%dT%H%M%SZ)-$label"
    mkdir -p -- "$dir"
    api="$(container api)"
    grafana_password="$(sed -n 's/^DEMO_GRAFANA_PASSWORD=//p' output-sink/demo/.env.demo)"
    # The API container has Python and shares the network with Grafana, so no extra tool is needed.
    GRAFANA_PASSWORD="$grafana_password" docker exec -i -e GRAFANA_PASSWORD -e "VIEW_TO=$view_to" "$api" python3 -I - \
        > "$dir/dashboard.png" 2> "$dir/dashboard.err" <<'PY' || true
import base64, os, sys, urllib.parse, urllib.request
query = urllib.parse.urlencode({"orgId": 1, "from": 1767225600000, "to": os.environ["VIEW_TO"],
                                "width": 1600, "height": 1340, "timeout": 60, "kiosk": "true"})
request = urllib.request.Request(f"http://grafana:3000/render/d/cdr-noc/cdr-noc?{query}")
token = base64.b64encode(f"admin:{os.environ['GRAFANA_PASSWORD']}".encode()).decode()
request.add_header("Authorization", f"Basic {token}")
with urllib.request.urlopen(request, timeout=90) as response:
    body = response.read()
if not body.startswith(b"\x89PNG"):
    sys.exit("Grafana did not return a PNG")
sys.stdout.buffer.write(body)
PY
    if [[ -s "$dir/dashboard.png" ]]; then rm -f -- "$dir/dashboard.err"; else rm -f -- "$dir/dashboard.png"; fi
    local path
    for path in health alerts "metrics?cell=CELL0002&limit=200"; do
        docker exec -i "$api" python3 -I - "$path" > "$dir/api-${path%%\?*}.json" 2>&1 <<'PY' || true
import sys, urllib.error, urllib.request
try:
    response = urllib.request.urlopen(f"http://127.0.0.1:8000/{sys.argv[1]}", timeout=20)
except urllib.error.HTTPError as error:
    response = error
print(response.read().decode())
PY
    done
    docker ps --format '{{.Names}}\t{{.Status}}' > "$dir/containers.txt"
    local end done_ now stats
    end="$(kafka_end 2>/dev/null || true)"
    done_="$(spark_end 2>/dev/null || true)"
    now="$(totals 2>/dev/null || true)"
    stats="$(docker stats --no-stream --format '{{.CPUPerc}},{{.MemUsage}}' "$(container spark)" 2>/dev/null | sed 's: / .*::' || true)"
    [[ -f "$run/timeline.csv" ]] || echo 'time_utc,label,sent_pct,kafka_offset,spark_offset,windows/calls,spark_cpu,spark_memory' > "$run/timeline.csv"
    printf '%s,%s,%s,%s,%s,%s,%s\n' "$(date -u +%FT%TZ)" "$label" "$(sent_pct)" "$end" "$done_" "$now" "$stats" >> "$run/timeline.csv"
    log "snapshot $label | kafka=$end spark=$done_ windows/calls=$now"
}

# ---------- steps ----------
step_begin() {
    log "dataset=$dataset run=$run_id"
    docker rm -f "$producer_name" >/dev/null 2>&1 || true
    # New containers, but keep the Grafana volume, so its plugin is not downloaded again.
    "${compose[@]}" rm -sf
    local volume
    for volume in clickhouse-data spark-state; do
        if docker volume inspect "${stack}_$volume" >/dev/null 2>&1; then docker volume rm "${stack}_$volume"; fi
    done
    kafka_topics --delete --if-exists --topic "$topic"
    topic_gone() { ! kafka_topics --list | grep -qx -- "$topic"; }
    wait_for 60 topic_gone
    kafka_topics --create --topic "$topic" --partitions 3 --replication-factor 1
    mkdir -p -- "$work/checkpoints" "reports/kafka-stream/$dataset" "reports/handoff/$dataset"
    # Spark containers run as UID 185 and write to these directories.
    chmod 777 "reports/kafka-stream/$dataset" "reports/handoff/$dataset" 2>/dev/null || true
    rm -f -- "$checkpoint"
    # The Airflow image has no gzip command.
    python3 -I -c 'import gzip, shutil, sys; shutil.copyfileobj(gzip.open(sys.argv[1]), sys.stdout.buffer)' \
        "$data_dir/cdr.jsonl.gz" > "$work/cdr.jsonl"
    expect "records in the input file" "$file_calls" "$(wc -l < "$work/cdr.jsonl")"
    "${compose[@]}" up -d --wait --pull never
    expect "empty table at the start" "0/0" "$(totals)"
    (( failed )) || touch "$run/started"
    snapshot start
}
step_produce() {
    local begin=$SECONDS
    if send_file "$rate"; then
        pass "producer sent the whole file in $((SECONDS - begin)) s, checkpoint at $(sent_pct)%"
    else
        fail "producer did not finish, checkpoint at $(sent_pct)%"
    fi
}
step_faults() {
    local before
    # 1. Spark crash: kill the JVM (PID 1 of the container) from the host PID namespace.
    wait_for 14400 sent_at_least 25
    before="$(restarts)"
    log "killing Spark at $(sent_pct)%"
    docker run --rm --pull=never --pid=host --user 0 --entrypoint kill "${SPARK_IMAGE:-spark-cdr-runtime:4.2.1}" \
        -9 "$(docker inspect -f '{{.State.Pid}}' "$(container spark)")"
    if wait_for 300 spark_restarted "$before"; then pass "Spark restarted by itself after kill -9"; else fail "Spark did not recover after kill -9"; fi
    snapshot after-spark-crash

    # 2. ClickHouse outage.
    wait_for 14400 sent_at_least 50
    before="$(totals)"
    log "stopping ClickHouse at $(sent_pct)%, totals $before"
    docker stop "$(container clickhouse)" >/dev/null
    snapshot clickhouse-down
    sleep 90
    docker start "$(container clickhouse)" >/dev/null
    if wait_for 900 totals_not "$before"; then pass "new windows arrived after the ClickHouse outage: $before -> $(totals)"; else fail "no new windows after the ClickHouse outage"; fi
    snapshot after-clickhouse-outage

    # 3. Producer crash: send_file must resume from the checkpoint.
    wait_for 14400 sent_at_least 75
    before="$(sent_pct)"
    log "killing the producer at $before%"
    if docker kill "$producer_name" >/dev/null && wait_for 900 sent_at_least "$((before + 1))"; then
        pass "producer resumed from its checkpoint after kill"
    else
        fail "producer did not resume after kill"
    fi
    snapshot after-producer-crash
}
# check_stream <name>: the stream has read all of Kafka and its totals are exact.
check_stream() {
    if wait_for 1800 drained; then pass "$1: Spark lag is zero"; else fail "$1: Spark lag is not zero"; fi
    wait_for 180 totals_are "$(stream_totals)" || true
    sleep 30    # a wrong late update would show up here
    expect "$1: windows/calls" "$(stream_totals)" "$(totals)"
}
step_stream_check() {
    check_stream "after faults"
    snapshot stream-done
}
step_resend() {
    rm -f -- "$checkpoint"
    if send_file "$fast"; then pass "whole file sent a second time"; else fail "second send did not finish"; fi
    check_stream "after resend"
    snapshot after-resend
}
# Runs a Spark script without its INFO/WARN lines and keeps the exit code.
quiet() { "$@" 2>&1 | { grep -vE ' INFO | WARN ' || true; }; }
run_reconcile() {
    quiet bash spark-pipeline/run_archive.sh "$dataset" | tee "$run/$step-archive.log"
    archive="reports/kafka-stream/$dataset/$(sed -n "s#^Output: reports/kafka-stream/$dataset/##p" "$run/$step-archive.log")"
    cp -- "$archive/summary.json" "$run/$step-summary.json"
}
summary_value() { python3 -I -c 'import json, sys; print(json.load(open(sys.argv[1]))[sys.argv[2]])' "$run/$step-summary.json" "$1"; }
step_reconcile() {
    quiet bash spark-pipeline/run_handoff.sh "$dataset" file | tee "$run/handoff.log"
    local handoff
    handoff="$(sed -n 's/^Output: //p' "$run/handoff.log")"
    run_reconcile
    if bash scripts/check_clickhouse_final.sh "$dataset" reconciled "$handoff" | tee "$run/check-reconciled.log"; then
        pass "reconciled table equals the batch reference, both injected alerts found"
    else
        fail "reconciled table differs, see check-reconciled.log"
    fi
    pass "exact duplicates dropped: $(summary_value exact_duplicate_rows)"
    snapshot reconciled
}
step_late() {
    local before
    before="$(late_window)"
    docker exec -i "$kafka" /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic "$topic" <<'JSON'
{"event_id":"LATE000001","subscriber_id":"S000009999","cell_id":"CELL0002","start_ts":"2026-01-01T00:05:40Z","end_ts":"2026-01-01T00:06:30Z","outcome":"DROPPED","schema_version":1}
{"event_id":"FUTURE0001","subscriber_id":"S000009999","cell_id":"CELL0002","start_ts":"2099-01-01T00:05:40Z","end_ts":"2099-01-01T00:06:30Z","outcome":"DROPPED","schema_version":1}
JSON
    run_reconcile
    expect "windows/calls with one late record" "$(final_windows)/$((file_calls + 1))" "$(totals)"
    expect "dropped calls in CELL0002 00:06" "$((before + 1))" "$(late_window)"
    expect "future record in quarantine" "1" "$(summary_value quarantine_rows)"
    snapshot after-late-record
}
step_summary() {
    local passed bad
    passed="$(grep -c $'\tPASS\t' "$run/results.tsv" || true)"
    bad="$(grep -c $'\tFAIL\t' "$run/results.tsv" || true)"
    {
        printf '# E2E run %s\n\nDataset: %s | PASS: %s | FAIL: %s\n\n' "$run_id" "$dataset" "$passed" "$bad"
        printf '| Time (UTC) | Step | Result | Check |\n|---|---|---|---|\n'
        awk -F'\t' '{printf "| %s | %s | %s | %s |\n", $1, $2, $3, $4}' "$run/results.tsv"
        printf '\n## Snapshots\n\n'
        local dir
        for dir in "$run"/snapshots/*/; do
            dir="$(basename -- "$dir")"
            if [[ -f "$run/snapshots/$dir/dashboard.png" ]]; then
                printf '### %s\n\n![%s](snapshots/%s/dashboard.png)\n\n' "$dir" "$dir" "$dir"
            else
                printf '### %s\n\nNo dashboard image, see dashboard.err.\n\n' "$dir"
            fi
        done
    } > "$run/summary.md"
    rm -f -- "$current"
    log "PASS=$passed FAIL=$bad | reports/evidence/$run_id/summary.md"
    # 16 checks in a full run: fewer means that a step did not finish.
    (( bad == 0 && passed >= 16 )) || exit 1
}

# ---------- run ----------
if [[ "$step" == snapshot ]]; then
    [[ -f "$run/started" ]] || { printf 'The stack is not started yet.\n'; exit 99; }
    snapshot "${2:-periodic}"
    exit 0
fi
declare -F "step_$step" >/dev/null || { printf 'Unknown step: %s\n' "$step" >&2; exit 2; }
mkdir -p -- "$run/logs"
if [[ "$step" == begin ]]; then
    printf '%s %s\n' "$dataset" "$run_id" > "$current"
elif [[ "$step" != summary && ! -f "$run/started" ]]; then
    printf 'begin did not succeed, skipping %s\n' "$step" >&2
    exit 1
fi
exec > >(tee -a "$run/logs/$step.log") 2>&1
# An unexpected error must also appear in the results.
trap 'code=$?; if (( code && ! failed )) && [[ "$step" != summary ]]; then record FAIL "step stopped with exit code $code, see logs/$step.log"; fi' EXIT
"step_$step"
exit "$failed"
