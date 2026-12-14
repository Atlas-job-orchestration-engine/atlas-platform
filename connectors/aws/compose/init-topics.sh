#!/usr/bin/env bash
set -euo pipefail

for worker in batch ec2-ssm lambda-sync lambda-async glue ecs; do
  for direction in command observed; do
    /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists \
      --topic "atlas.execution.${direction}.aws.${worker}.v1" --partitions 3 --replication-factor 1
  done
done
