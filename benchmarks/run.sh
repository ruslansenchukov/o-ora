#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
mkdir -p results
# Preserve previous runs in a separate directory.
if compgen -G 'results/*.json*' >/dev/null || compgen -G 'results/*.csv' >/dev/null; then
  archive="results/archive-$(date +%Y%m%d-%H%M%S)-$$"
  mkdir -p "$archive"
  find results -maxdepth 1 -type f \( -name '*.json*' -o -name '*.csv' \) -exec mv {} "$archive/" \;
fi
dc=(docker compose -p oora-benchmark -f compose.yaml)
trap '"${dc[@]}" stop trino >/dev/null 2>&1 || true' EXIT
"${dc[@]}" up -d --wait oracle
"${dc[@]}" build runner spark trino
"${dc[@]}" run --rm runner python generate_data.py
status=0
"${dc[@]}" run --rm spark || status=1
"${dc[@]}" up -d trino
"${dc[@]}" run --rm runner python trino_benchmark.py || status=1
"${dc[@]}" stop trino
"${dc[@]}" run --rm runner python report.py || status=1
exit "$status"
