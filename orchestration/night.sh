#!/usr/bin/env bash
# Unattended server run: get missing images, load the Grafana plugin, run dev, then standard only if dev passed.
# Usage, from the repository root: bash orchestration/night.sh
# It continues in the background and writes reports/night.log; a second copy refuses to start.
# Needs reports/grafana-plugins.tgz (the plugins directory of a working Grafana), so grafana.com is not used.
set -Euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
if [[ "${1:-}" != --background ]]; then
    [[ -f reports/grafana-plugins.tgz ]] || { echo "NOT STARTED: reports/grafana-plugins.tgz is missing, copy it first"; exit 1; }
    if ! flock -n reports/night.lock true; then echo "NOT STARTED: another copy is already running"; exit 1; fi
    nohup bash orchestration/night.sh --background > reports/night.log 2>&1 < /dev/null &
    echo "STARTED. Progress: cat reports/night.log"
    exit 0
fi
exec 9> reports/night.lock
flock -n 9 || { echo "another copy is already running"; exit 1; }
say() { printf '%s  %s\n' "$(date -u +%FT%TZ)" "$*"; }

for image in grafana/grafana:13.0.14 grafana/grafana-image-renderer:v5.12.14; do
    until docker image inspect "$image" >/dev/null 2>&1; do
        say "pulling $image"
        if docker pull -q "docker.iranserver.com/$image"; then
            docker tag "docker.iranserver.com/$image" "$image"
        else
            docker pull -q "$image" || sleep 10
        fi
    done
    say "image ready: $image"
done

for project in spark-cdr-demo spark-cdr-standard; do
    docker volume create --label "com.docker.compose.project=$project" \
        --label com.docker.compose.volume=grafana-data "${project}_grafana-data" >/dev/null
    docker run --rm -i --pull=never --user 0 --entrypoint sh -v "${project}_grafana-data:/data" \
        grafana/grafana:13.0.14 -c 'tar -xzf - -C /data && chown -R 472:0 /data' < reports/grafana-plugins.tgz ||
        { say "STOPPED: could not load the Grafana plugin"; exit 1; }
done
say "Grafana plugin loaded"

newest() { ls -d reports/evidence/*-"$1" 2>/dev/null | tail -1; }
# start <dataset>: trigger the DAG and wait until its evidence directory exists.
start() {
    local old; old="$(newest "$1")"
    docker exec cdr-airflow-airflow-1 /entrypoint airflow dags trigger cdr_e2e --conf "{\"dataset\": \"$1\"}" >/dev/null || return 1
    for _ in $(seq 60); do
        run="$(newest "$1")"
        if [[ -n "$run" && "$run" != "$old" ]]; then say "$1 started: $run"; return 0; fi
        sleep 5
    done
    return 1
}
# finish <minutes>: wait for the summary of $run and check it.
finish() {
    for _ in $(seq "$(( $1 * 6 ))"); do
        [[ -f "$run/summary.md" ]] && break
        sleep 10
    done
    sleep 5
    say "$run: $(grep -c $'\tPASS\t' "$run/results.tsv") PASS, $(grep -c $'\tFAIL\t' "$run/results.tsv") FAIL, $(find "$run" -name dashboard.png | wc -l) dashboard images"
    local bad
    for bad in $(awk -F'\t' '$3 == "FAIL" {print $2}' "$run/results.tsv" | sort -u); do
        say "last lines of the failed step $bad:"; tail -12 "$run/logs/$bad.log"
    done
    [[ -f "$run/summary.md" ]] && grep -q '| PASS: 16 | FAIL: 0$' "$run/summary.md"
}

start dev || { say "STOPPED: dev did not start"; exit 1; }
finish 60 || { say "STOPPED: dev did not pass, standard was NOT started"; exit 1; }
# Leave the resources of the server to the standard run.
docker compose --env-file config/.env.dev --env-file output-sink/demo/.env.demo -f output-sink/demo/compose.yaml --profile evidence stop
start standard || { say "STOPPED: standard did not start"; exit 1; }
if finish 480; then say "DONE: standard passed"; else say "DONE: standard has failures, see $run/summary.md"; exit 1; fi
