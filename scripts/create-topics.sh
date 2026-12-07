#!/usr/bin/env bash
set -euo pipefail

BOOTSTRAP="localhost:9092"
KAFKA_CONTAINER="tradeflow-kafka"

create() {
  local name="$1" partitions="$2" retention_ms="$3"
  docker exec "$KAFKA_CONTAINER" kafka-topics \
    --bootstrap-server "$BOOTSTRAP" \
    --create --if-not-exists \
    --topic "$name" \
    --partitions "$partitions" \
    --replication-factor 1 \
    --config "retention.ms=$retention_ms"
}

create trades 6 604800000 # 7 days
create quotes 6 604800000 # 7 days
create quotes-dlq 3 1209600000 # 14 days


echo "Topics:"
docker exec "$KAFKA_CONTAINER" kafka-topics --bootstrap-server "$BOOTSTRAP" --list