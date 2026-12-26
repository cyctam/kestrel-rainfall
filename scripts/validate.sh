#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

echo "[1/3] Python syntax"
python -m compileall -q examples scripts

echo "[2/3] Shell syntax"
bash -n scripts/smoke-test.sh
bash -n jupyter/start.sh

echo "[3/3] Compose configuration"
docker compose --profile master config --quiet

echo "Validation passed."
