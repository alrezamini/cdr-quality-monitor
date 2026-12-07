#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"
echo "Starting Independent Storage & Benchmark Lab (Tasks 7 & 8)..."
docker compose up --abort-on-container-exit --exit-code-from lab-runner
docker compose down --remove-orphans
echo ""
echo "=========================================================="
echo "Generated Deliverables:"
ls -lh docs/
echo "=========================================================="
