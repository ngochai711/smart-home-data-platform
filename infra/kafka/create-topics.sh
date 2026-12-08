#!/bin/sh
# Creates the Kafka topics defined in contracts/README.md.
# Safe to run many times: existing topics are left unchanged.
set -eu

BOOTSTRAP="${KAFKA_BOOTSTRAP:-kafka:9092}"
TOPICS_CMD=/opt/kafka/bin/kafka-topics.sh

create_topic() {
  name="$1"
  partitions="$2"
  retention_ms="$3"

  "$TOPICS_CMD" --bootstrap-server "$BOOTSTRAP" \
    --create --if-not-exists \
    --topic "$name" \
    --partitions "$partitions" \
    --replication-factor 1 \
    --config retention.ms="$retention_ms"
}

# Valid readings. Key = device_id, so each device keeps its order within one partition.
# Retention 7 days: Spark copies everything to the bronze layer, Kafka is only a buffer.
create_topic sensor.readings 3 604800000

# Messages that failed schema validation, kept longer for investigation (14 days).
create_topic sensor.readings.dlq 1 1209600000

echo "Topics:"
"$TOPICS_CMD" --bootstrap-server "$BOOTSTRAP" --list
