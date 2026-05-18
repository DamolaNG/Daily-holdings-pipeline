#!/usr/bin/env bash
# Create daily topics from config/topics.yml.
# Idempotent — re-running just no-ops on existing topics.

set -euo pipefail

BUSINESS_DATE="${1:-$(date -u +%Y-%m-%d)}"
BDATE_COMPACT="${BUSINESS_DATE//-/}"

BROKER="${KAFKA_BOOTSTRAP_SERVERS:-localhost:9092}"

create() {
  local name="$1"
  local partitions="$2"
  local retention_ms="$3"

  echo "→ creating ${name} (partitions=${partitions})"
  docker compose exec -T kafka kafka-topics \
    --bootstrap-server "${BROKER}" \
    --create --if-not-exists \
    --topic "${name}" \
    --partitions "${partitions}" \
    --replication-factor 1 \
    --config "retention.ms=${retention_ms}" \
    --config "cleanup.policy=delete"
}

# Order matches config/topics.yml
create "holdings.raw.${BDATE_COMPACT}"             12  259200000
create "holdings.validated.${BDATE_COMPACT}"       12  259200000
create "holdings.raw.${BDATE_COMPACT}.dlq"          3  604800000
create "holdings.enriched.${BDATE_COMPACT}"        12  259200000
create "holdings.control.${BDATE_COMPACT}"          1  604800000

echo "done."
