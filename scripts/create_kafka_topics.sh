#!/usr/bin/env bash
# Create all canonical Kafka topics aligned with configs/kafka_topics.yaml.
set -euo pipefail

BOOTSTRAP="${1:-localhost:9092}"
KAFKA_BIN="${KAFKA_BIN:-kafka-topics.sh}"

create_topic() {
  local name="$1" parts="$2" repl="$3" retention_ms="$4"
  echo "Ensuring topic ${name} (partitions=${parts}, rf=${repl}, retention.ms=${retention_ms})..."
  "${KAFKA_BIN}" --bootstrap-server "${BOOTSTRAP}" \
    --create --if-not-exists \
    --topic "${name}" \
    --partitions "${parts}" \
    --replication-factor "${repl}" \
    --config "retention.ms=${retention_ms}"
}

create_topic "transactions-raw" 6 1 604800000
create_topic "transactions-features" 6 1 604800000
create_topic "transactions-invalid" 3 1 1209600000
create_topic "transactions-scored" 6 1 604800000
create_topic "fraud-alerts" 3 1 2592000000

echo "Active topics:"
"${KAFKA_BIN}" --bootstrap-server "${BOOTSTRAP}" --list
