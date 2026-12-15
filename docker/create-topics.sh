#!/usr/bin/env bash
set -euo pipefail

TOPICS=(
  "activation.requested"
  "billing.events"
  "provisioning.events"
  "activation.events"
  "activation.requested.dlq"
  "billing.events.dlq"
  "provisioning.events.dlq"
  "activation.events.dlq"
)

for t in "${TOPICS[@]}"; do
  /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka:9092 \
    --create --if-not-exists \
    --topic "$t" \
    --partitions 3 \
    --replication-factor 1 \
    --config retention.ms=604800000
done

echo "Topics creados correctamente."
