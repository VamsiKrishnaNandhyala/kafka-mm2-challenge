#!/usr/bin/env bash
# =============================================================================
# lib.sh — shared helpers for the challenge automation scripts.
# =============================================================================
set -euo pipefail

# Topic and cluster coordinates (in-network listeners).
TOPIC="${TOPIC:-commit-log}"
PRIMARY_BROKER="${PRIMARY_BROKER:-primary-kafka:19092}"
STANDBY_BROKER="${STANDBY_BROKER:-standby-kafka:19094}"

COMPOSE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../docker" && pwd)"
COMPOSE="docker compose -f ${COMPOSE_DIR}/docker-compose.yml"

# Colour output.
RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[0;33m'; BLUE='\033[0;34m'; NC='\033[0m'

log()  { echo -e "${BLUE}[INFO]${NC}  $*"; }
ok()   { echo -e "${GREEN}[ OK ]${NC}  $*"; }
warn() { echo -e "${YELLOW}[WARN]${NC}  $*"; }
err()  { echo -e "${RED}[FAIL]${NC}  $*"; }

# Run kafka CLI tooling inside the primary broker container.
kafka_primary() {
  ${COMPOSE} exec -T primary-kafka /opt/kafka/bin/"$@"
}

# Run kafka CLI tooling inside the standby broker container.
kafka_standby() {
  ${COMPOSE} exec -T standby-kafka /opt/kafka/bin/"$@"
}

# Produce N events into the primary cluster via the producer container.
produce() {
  local count="$1"
  ${COMPOSE} exec -T producer producer --count "${count}" \
      --bootstrap-server "${PRIMARY_BROKER}" --topic "${TOPIC}"
}

# Count committed messages on a topic for a given broker container function.
# Sums the high-water marks across all partitions.
count_messages() {
  local broker_fn="$1" broker="$2"
  ${COMPOSE} exec -T "${broker_fn}" /opt/kafka/bin/kafka-get-offsets.sh \
      --bootstrap-server "${broker}" --topic "${TOPIC}" --time -1 2>/dev/null \
    | awk -F: '{sum += $3} END {print sum+0}'
}

count_primary() { count_messages primary-kafka "${PRIMARY_BROKER}"; }
count_standby() { count_messages standby-kafka "${STANDBY_BROKER}"; }

# Wait until the standby topic reaches at least the expected count (or timeout).
wait_for_replication() {
  local expected="$1" timeout="${2:-60}" elapsed=0 actual
  while (( elapsed < timeout )); do
    actual="$(count_standby)"
    if (( actual >= expected )); then
      ok "Standby reached ${actual} >= ${expected} messages."
      return 0
    fi
    sleep 2; elapsed=$((elapsed + 2))
  done
  actual="$(count_standby)"
  warn "Timed out after ${timeout}s waiting for replication (standby=${actual}, expected=${expected})."
  return 1
}

# Tail MirrorMaker 2 logs for a regex within a timeout. Returns 0 if matched.
wait_for_mm2_log() {
  local pattern="$1" timeout="${2:-60}" elapsed=0
  while (( elapsed < timeout )); do
    if ${COMPOSE} logs mirrormaker2 2>&1 | grep -Eq "${pattern}"; then
      return 0
    fi
    sleep 2; elapsed=$((elapsed + 2))
  done
  return 1
}
