#!/usr/bin/env bash
# =============================================================================
# verify.sh — standalone verification helpers you can run manually at any time.
#
#   scripts/verify.sh counts    # print primary/standby message counts
#   scripts/verify.sh sample    # print a few replicated records on standby
#   scripts/verify.sh logs      # print MM2 feature-related log lines
# =============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=lib.sh
source "${SCRIPT_DIR}/lib.sh"

cmd="${1:-counts}"

case "${cmd}" in
  counts)
    log "Primary '${TOPIC}' messages : $(count_primary)"
    log "Standby '${TOPIC}' messages : $(count_standby)"
    ;;
  sample)
    log "Sampling up to 5 records from standby topic '${TOPIC}'..."
    kafka_standby kafka-console-consumer.sh --bootstrap-server "${STANDBY_BROKER}" \
        --topic "${TOPIC}" --from-beginning --max-messages 5 --timeout-ms 10000 || true
    ;;
  logs)
    log "MirrorMaker 2 feature log lines:"
    ${COMPOSE} logs mirrormaker2 2>&1 \
      | grep -E "DATA LOSS|TruncationDetectedException|RECOVERY|Topic reset detected|reset to earliest" \
      || warn "No feature log lines found yet."
    ;;
  *)
    err "Unknown command '${cmd}'. Use: counts | sample | logs"
    exit 2
    ;;
esac
