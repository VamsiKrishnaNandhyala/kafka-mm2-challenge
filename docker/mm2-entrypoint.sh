#!/usr/bin/env bash
# =============================================================================
# Launches Enhanced MirrorMaker 2 with the mm2-enhancements jar on the
# classpath. The single argument is the path to the mm2 properties file.
# =============================================================================
set -euo pipefail

CONFIG_FILE="${1:-/opt/mm2/config/mm2.properties}"

if [[ ! -f "${CONFIG_FILE}" ]]; then
  echo "ERROR: MirrorMaker 2 config not found at ${CONFIG_FILE}" >&2
  exit 1
fi

echo "Starting Enhanced MirrorMaker 2 with config: ${CONFIG_FILE}"
echo "Enhancement jar on classpath: /opt/kafka/libs/mm2-enhancements.jar"

exec /opt/kafka/bin/connect-mirror-maker.sh "${CONFIG_FILE}"
