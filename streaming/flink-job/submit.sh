#!/usr/bin/env bash
set -euo pipefail

FLINK_MASTER=${FLINK_MASTER:-flink-jobmanager:8081}
KAFKA_BOOTSTRAP_SERVERS=${KAFKA_BOOTSTRAP_SERVERS:-redpanda:9092}

for i in $(seq 1 60); do
  if /opt/flink/bin/flink list -m "${FLINK_MASTER}" >/dev/null 2>&1; then
    break
  fi
  sleep 2
done

/opt/flink/bin/flink run -d -m "${FLINK_MASTER}" \
  /opt/flink/usrlib/telemetry-job.jar \
  --kafkaBootstrapServers "${KAFKA_BOOTSTRAP_SERVERS}"
