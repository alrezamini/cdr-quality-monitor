#!/usr/bin/env bash
# Smoke test for the full stack.
# Run this script from the repository root after "docker compose up -d".
# The script stops with an error at the first failed check.
set -euo pipefail

# Load the shared settings.
set -a
# shellcheck disable=SC1091
source .env
set +a

TIMEOUT_SECONDS="${TIMEOUT_SECONDS:-300}"

# Wait until a service is healthy.
wait_healthy() {
  local service="$1"
  local waited=0
  echo "Waiting for ${service} to become healthy..."
  while true; do
    local cid status
    cid="$(docker compose ps -q "${service}")"
    status="$(docker inspect -f '{{.State.Health.Status}}' "${cid}" 2>/dev/null || echo unknown)"
    if [[ "${status}" == "healthy" ]]; then
      echo "OK: ${service} is healthy."
      return 0
    fi
    if (( waited >= TIMEOUT_SECONDS )); then
      echo "FAIL: ${service} is not healthy after ${TIMEOUT_SECONDS} seconds (status: ${status})."
      docker compose logs --tail=50 "${service}"
      return 1
    fi
    sleep 5
    waited=$(( waited + 5 ))
  done
}

# Wait until a one-shot service stops, then check its exit code.
wait_completed() {
  local service="$1"
  local waited=0
  echo "Waiting for ${service} to complete..."
  while true; do
    local cid state code
    cid="$(docker compose ps -a -q "${service}")"
    state="$(docker inspect -f '{{.State.Status}}' "${cid}" 2>/dev/null || echo unknown)"
    if [[ "${state}" == "exited" ]]; then
      code="$(docker inspect -f '{{.State.ExitCode}}' "${cid}")"
      if [[ "${code}" == "0" ]]; then
        echo "OK: ${service} completed."
        return 0
      fi
      echo "FAIL: ${service} stopped with exit code ${code}."
      docker compose logs --tail=50 "${service}"
      return 1
    fi
    if (( waited >= TIMEOUT_SECONDS )); then
      echo "FAIL: ${service} did not complete after ${TIMEOUT_SECONDS} seconds."
      docker compose logs --tail=50 "${service}"
      return 1
    fi
    sleep 5
    waited=$(( waited + 5 ))
  done
}

# Check that a long-running service did not fail.
# The service can be "running" or can stop with exit code 0.
check_not_failed() {
  local service="$1"
  sleep 10
  local cid state code
  cid="$(docker compose ps -a -q "${service}")"
  state="$(docker inspect -f '{{.State.Status}}' "${cid}" 2>/dev/null || echo unknown)"
  code="$(docker inspect -f '{{.State.ExitCode}}' "${cid}" 2>/dev/null || echo 1)"
  if [[ "${state}" == "running" ]] || [[ "${state}" == "exited" && "${code}" == "0" ]]; then
    echo "OK: ${service} state is ${state}."
    return 0
  fi
  echo "FAIL: ${service} state is ${state}, exit code ${code}."
  docker compose logs --tail=50 "${service}"
  return 1
}

echo "=== 1. Check the service health ==="
wait_healthy kafka
wait_healthy namenode
wait_healthy datanode
wait_healthy spark-master
wait_completed kafka-init
wait_completed hdfs-init
wait_healthy dashboard
check_not_failed producer

echo "=== 2. Check the Kafka topic ==="
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server "${KAFKA_BOOTSTRAP}" --describe --topic "${KAFKA_TOPIC_CDR}"

echo "=== 3. Check the HDFS folders ==="
docker compose exec -T namenode hdfs dfs -test -d "${HDFS_RAW_DIR}"
docker compose exec -T namenode hdfs dfs -test -d "${HDFS_CURATED_DIR}"
echo "OK: ${HDFS_RAW_DIR} and ${HDFS_CURATED_DIR} exist."

echo "=== 4. Run a Spark job that writes to HDFS ==="
docker compose exec -T spark-master /opt/spark/bin/spark-submit \
  --master "${SPARK_MASTER_URL}" \
  /opt/spark-jobs/smoke_job.py

echo "=== 5. Check the dashboard ==="
curl --fail --silent "http://localhost:${DASHBOARD_PORT}/health"
echo
echo "ALL SMOKE TESTS PASSED."
