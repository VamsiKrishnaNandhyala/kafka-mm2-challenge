#!/usr/bin/env bash
# =============================================================================
# build.sh — build both Maven modules and both Docker images.
# =============================================================================
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT_DIR}"

echo "[build] Building producer module..."
( cd producer && mvn -q -B clean package )

echo "[build] Building mm2-enhancements module..."
( cd mm2-enhancements && mvn -q -B clean package )

echo "[build] Building Docker images..."
docker compose -f docker/docker-compose.yml build

echo "[build] Done."
