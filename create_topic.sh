#!/bin/bash

set -e

/opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka:9092 \
    --create \
    --if-not-exists \
    --topic "$TOPIC" \
    --partitions "$PARTITIONS" \
    --replication-factor "$REPLICATION_FACTOR"

echo "Topic $TOPIC created successfully."

/opt/kafka/bin/kafka-topics.sh \
--bootstrap-server kafka:9092 \
--create \
--if-not-exists \
--topic "$CHECKPOINT_TOPIC" \
--partitions 1 \
--replication-factor "$REPLICATION_FACTOR" \
--config cleanup.policy=compact

echo "Topic $CHECKPOINT_TOPIC created successfully."