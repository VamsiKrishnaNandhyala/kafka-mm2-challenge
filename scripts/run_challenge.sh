#!/usr/bin/env bash
# =============================================================================
# run_challenge.sh — compatible with bash 3.2+ (macOS default shell)
# Usage:
#   bash scripts/run_challenge.sh
#   bash scripts/run_challenge.sh --no-build
#   bash scripts/run_challenge.sh --keep-up
# =============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
source "${SCRIPT_DIR}/lib.sh"

BUILD=1
KEEP_UP=0
for arg in "$@"; do
  case "${arg}" in
    --no-build) BUILD=0 ;;
    --keep-up)  KEEP_UP=1 ;;
    *) err "Unknown argument: ${arg}"; exit 2 ;;
  esac
done

# bash 3.2 compatible result tracking (no associative arrays)
RESULT_NORMAL="SKIPPED"
RESULT_TRUNCATION="SKIPPED"
RESULT_RESET="SKIPPED"

cleanup() {
  if [ "${KEEP_UP}" -eq 0 ]; then
    log "Tearing down the environment..."
    ${COMPOSE} down -v --remove-orphans >/dev/null 2>&1 || true
  else
    warn "--keep-up set; leaving the stack running."
  fi
}
trap cleanup EXIT

# ---------------------------------------------------------------------------
# 0. Bring up the environment.
# ---------------------------------------------------------------------------
bring_up() {
  log "Bringing up the Docker environment..."
  if [ "${BUILD}" -eq 1 ]; then
    ${COMPOSE} build
  fi
  ${COMPOSE} up -d
  log "Waiting for both Kafka clusters to become healthy..."
  ${COMPOSE} up -d --wait primary-kafka standby-kafka
  ok "Both Kafka clusters are healthy."

  log "Creating source topic '${TOPIC}' on the primary cluster..."
  kafka_primary kafka-topics.sh --bootstrap-server "${PRIMARY_BROKER}" \
      --create --if-not-exists --topic "${TOPIC}" \
      --partitions 1 --replication-factor 1
  ok "Topic '${TOPIC}' ready."

  log "Restarting MirrorMaker 2 to bind to the fresh topic..."
  ${COMPOSE} restart mirrormaker2 >/dev/null
  sleep 8
  ok "MirrorMaker 2 running."
}

# ---------------------------------------------------------------------------
# Test 1: Normal replication.
# ---------------------------------------------------------------------------
test_normal_replication() {
  echo
  log "============ TEST 1: NORMAL REPLICATION ============"
  local n=200
  log "Producing ${n} events into primary..."
  produce "${n}"

  local primary_count
  primary_count="$(count_primary)"
  log "Primary now holds ${primary_count} messages on '${TOPIC}'."
  log "Verification command:"
  echo "    docker compose -f docker/docker-compose.yml exec primary-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server ${PRIMARY_BROKER} --topic ${TOPIC} --time -1"

  if wait_for_replication "${primary_count}" 90; then
    local standby_count
    standby_count="$(count_standby)"
    if [ "${standby_count}" -ge "${primary_count}" ]; then
      ok "Replication verified: primary=${primary_count}, standby=${standby_count}."
      RESULT_NORMAL="PASS"
      return 0
    fi
  fi
  err "Normal replication did not converge."
  RESULT_NORMAL="FAIL"
}

# ---------------------------------------------------------------------------
# Test 2: Log truncation → MM2 must detect data loss and fail fast.
# ---------------------------------------------------------------------------
test_log_truncation() {
  echo
  log "============ TEST 2: LOG TRUNCATION DETECTION ============"
  log "Pausing MirrorMaker 2 so the source advances without being replicated..."
  ${COMPOSE} stop mirrormaker2 >/dev/null

  log "Producing a batch, then applying aggressive retention to delete it..."
  produce 300

  kafka_primary kafka-configs.sh --bootstrap-server "${PRIMARY_BROKER}" \
      --alter --topic "${TOPIC}" \
      --add-config "retention.ms=1000,segment.ms=1000,max.compaction.lag.ms=1000,file.delete.delay.ms=0" >/dev/null

  ok "Retention set to 1s; producing a second batch to roll segments..."
  produce 300
  log "Waiting for the source broker to delete expired segments..."
  sleep 12

  local earliest
  earliest="$(kafka_primary kafka-get-offsets.sh \
      --bootstrap-server "${PRIMARY_BROKER}" --topic "${TOPIC}" --time -2 2>/dev/null \
    | awk -F: '{print $3}')"
  log "Earliest retained offset on source is now ${earliest} (records below it are lost)."

  log "Restarting MirrorMaker 2; it should DETECT DATA LOSS and fail fast..."
  ${COMPOSE} start mirrormaker2 >/dev/null

  if wait_for_mm2_log "DATA LOSS|TruncationDetectedException|truncation" 60; then
    ok "MirrorMaker 2 logged a truncation/data-loss error as expected."
    log "Verification command:"
    echo "    docker compose -f docker/docker-compose.yml logs mirrormaker2 | grep -E 'DATA LOSS|TruncationDetectedException'"
    RESULT_TRUNCATION="PASS"
  else
    err "Did not observe a truncation/data-loss error in MM2 logs."
    RESULT_TRUNCATION="FAIL"
  fi

  # Restore sane retention for the next test.
  kafka_primary kafka-configs.sh --bootstrap-server "${PRIMARY_BROKER}" \
      --alter --topic "${TOPIC}" \
      --delete-config "retention.ms,segment.ms,max.compaction.lag.ms,file.delete.delay.ms" \
      >/dev/null 2>&1 || true
}

# ---------------------------------------------------------------------------
# Test 3: Topic reset → MM2 must auto-recover.
# ---------------------------------------------------------------------------
test_topic_reset() {
  echo
  log "============ TEST 3: TOPIC RESET RECOVERY ============"
  log "Deleting and recreating the source topic to simulate a reset..."
  kafka_primary kafka-topics.sh --bootstrap-server "${PRIMARY_BROKER}" \
      --delete --topic "${TOPIC}" || true
  sleep 5
  kafka_primary kafka-topics.sh --bootstrap-server "${PRIMARY_BROKER}" \
      --create --if-not-exists --topic "${TOPIC}" \
      --partitions 1 --replication-factor 1
  ok "Topic '${TOPIC}' recreated."

  log "Producing a fresh batch into the recreated topic..."
  sleep 3
  produce 150

  if wait_for_mm2_log "RECOVERY: topic reset|Topic reset detected|reset to earliest" 90; then
    ok "MirrorMaker 2 logged a topic-reset recovery event as expected."
  else
    warn "Recovery log line not seen; checking replication convergence instead."
  fi

  if wait_for_replication 150 90; then
    ok "Replication resumed automatically after topic reset."
    log "Verification command:"
    echo "    docker compose -f docker/docker-compose.yml logs mirrormaker2 | grep -E 'RECOVERY|reset to earliest'"
    RESULT_RESET="PASS"
  else
    err "Replication did not resume after topic reset."
    RESULT_RESET="FAIL"
  fi
}

# ---------------------------------------------------------------------------
# Summary.
# ---------------------------------------------------------------------------
summary() {
  echo
  log "==================== SUMMARY ===================="
  local overall=0

  if [ "${RESULT_NORMAL}" = "PASS" ]; then
    ok    "normal     test: PASS"
  else
    err   "normal     test: ${RESULT_NORMAL}"; overall=1
  fi

  if [ "${RESULT_TRUNCATION}" = "PASS" ]; then
    ok    "truncation test: PASS"
  else
    err   "truncation test: ${RESULT_TRUNCATION}"; overall=1
  fi

  if [ "${RESULT_RESET}" = "PASS" ]; then
    ok    "reset      test: PASS"
  else
    err   "reset      test: ${RESULT_RESET}"; overall=1
  fi

  echo
  if [ "${overall}" -eq 0 ]; then
    ok "ALL TESTS PASSED."
  else
    err "ONE OR MORE TESTS FAILED."
  fi
  return "${overall}"
}

main() {
  bring_up
  test_normal_replication
  test_log_truncation
  test_topic_reset
  summary
}

main "$@"
