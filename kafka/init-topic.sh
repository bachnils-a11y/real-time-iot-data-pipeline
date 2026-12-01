#!/bin/bash
set -euo pipefail
bin=/opt/kafka/bin
"$bin/kafka-topics.sh" --bootstrap-server kafka:9092 --create --if-not-exists \
  --topic sensor-events --partitions 3 --replication-factor 1 --config retention.ms=86400000
actual=$("$bin/kafka-topics.sh" --bootstrap-server kafka:9092 --describe --topic sensor-events)
printf '%s\n' "$actual"
if ! printf '%s\n' "$actual" | head -n 1 | grep -Eq 'PartitionCount: 3[[:space:]]+ReplicationFactor: 1'; then
  echo "Expected exactly 3 partitions and replication factor 1; refusing to alter existing data." >&2
  exit 1
fi
# Apply the declared retention policy idempotently; never delete/recreate a topic.
"$bin/kafka-configs.sh" --bootstrap-server kafka:9092 --entity-type topics \
  --entity-name sensor-events --alter --add-config retention.ms=86400000
