#!/bin/bash
# Creates the project topics. Safe to run again: existing topics are kept.
set -euo pipefail
BOOTSTRAP=${BOOTSTRAP:-kafka:9092}
RETENTION_MS=${RETENTION_MS:-21600000}   # 6 hours

create() {
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$1" --partitions "$2" --replication-factor 1 --config retention.ms="$RETENTION_MS"
}

create pump.create 6
create pump.trade 6
create pump.complete 6
create pump.meta 6
create pump.gaps 1

/opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --describe | grep -E "^Topic:"
