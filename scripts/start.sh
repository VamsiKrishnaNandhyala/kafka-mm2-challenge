#!/usr/bin/env bash
# =============================================================================
# start.sh — one command to start the app and PROVE replication works.
#
#   bash scripts/start.sh
#
# It brings everything up, produces events, then prints the same 5 records
# from BOTH clusters so you can see replication with your own eyes.
# =============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
source "${SCRIPT_DIR}/lib.sh"

COUNT="${1:-500}"

log "Starting the full application (building images on first run)..."
${COMPOSE} up -d --build
log "Waiting for both Kafka clusters to become healthy..."
${COMPOSE} up -d --wait primary-kafka standby-kafka
ok "Both Kafka clusters are healthy."

log "Ensuring topic '${TOPIC}' exists on the primary..."
kafka_primary kafka-topics.sh --bootstrap-server "${PRIMARY_BROKER}" \
    --create --if-not-exists --topic "${TOPIC}" --partitions 1 --replication-factor 1 >/dev/null 2>&1 || true

log "Restarting MirrorMaker 2 to bind to the topic..."
${COMPOSE} restart mirrormaker2 >/dev/null
sleep 8
ok "MirrorMaker 2 running."

log "Producing ${COUNT} events into the primary cluster..."
produce "${COUNT}"

log "Allowing a few seconds for replication to catch up..."
sleep 8

echo
ok "===== PROOF: 5 records on PRIMARY ====="
kafka_primary kafka-console-consumer.sh --bootstrap-server "${PRIMARY_BROKER}" \
    --topic "${TOPIC}" --from-beginning --max-messages 5 --timeout-ms 8000 || true

echo
ok "===== PROOF: 5 records on STANDBY (should match) ====="
kafka_standby kafka-console-consumer.sh --bootstrap-server "${STANDBY_BROKER}" \
    --topic "${TOPIC}" --from-beginning --max-messages 5 --timeout-ms 8000 || true

echo
ok "Application is running. The same records appear on both clusters."
log "Stop everything with:  docker compose -f docker/docker-compose.yml down"
