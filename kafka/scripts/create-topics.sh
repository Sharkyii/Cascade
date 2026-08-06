#!/bin/bash
# Creates the topics Cascade needs against the local Kafka broker.
# Partition counts and retention match docs/ARCHITECTURE.md section 4.1.
# This script is idempotent: --if-not-exists means re-running it is a no-op
# on topics that already exist.
set -euo pipefail

BROKER="kafka:29092"

create_topic() {
  local name="$1" partitions="$2" retention_ms="$3" cleanup="$4"
  echo "creating topic ${name} (partitions=${partitions}, retention=${retention_ms}, cleanup=${cleanup})"
  kafka-topics --bootstrap-server "${BROKER}" --create --if-not-exists \
    --topic "${name}" \
    --partitions "${partitions}" \
    --replication-factor 1 \
    --config "retention.ms=${retention_ms}" \
    --config "cleanup.policy=${cleanup}"
}

# 30 days
THIRTY_DAYS=2592000000
# 7 days
SEVEN_DAYS=604800000
# 90 days
NINETY_DAYS=7776000000
# effectively forever for local dev; a real deployment sets this to -1
FOREVER=-1

create_topic news.raw.v1        12 "${THIRTY_DAYS}" delete
create_topic news.deduped.v1    12 "${THIRTY_DAYS}" delete
create_topic news.resolved.v1   24 "${SEVEN_DAYS}"  delete
create_topic news.events.v1     24 "${FOREVER}"     compact
create_topic news.impacts.v1    24 "${NINETY_DAYS}" delete
create_topic security.master.v1  6 "${FOREVER}"     compact

# Deliberately separate from the news.* lineage -- see
# schemas/avro/social_raw_v1.avsc and docs/DATA_SOURCES.md. Shorter
# retention than news.raw.v1: this is a lower-durability signal, not a
# source of truth candidate.
create_topic social.raw.v1       6 "${SEVEN_DAYS}"  delete

create_topic news.raw.v1.dlq       3 "${NINETY_DAYS}" delete
create_topic news.deduped.v1.dlq   3 "${NINETY_DAYS}" delete
create_topic news.resolved.v1.dlq  3 "${NINETY_DAYS}" delete
create_topic news.events.v1.dlq    3 "${NINETY_DAYS}" delete

echo "done. current topics:"
kafka-topics --bootstrap-server "${BROKER}" --list
