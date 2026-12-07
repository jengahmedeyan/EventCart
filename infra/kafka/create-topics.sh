#!/usr/bin/env bash
# Creates every EventCart topic and makes its settings match this file.
# Runs in the "kafka-init" container (apache/kafka image) after the broker is healthy.
# Safe to run again: existing topics are kept and only their settings are updated.
#
# Names must match packages/contracts/src/topics.ts (a unit test checks this file).
# The reasoning behind every value is in docs/03-kafka-topics.md.
set -euo pipefail

BOOTSTRAP="${BOOTSTRAP_SERVER:?BOOTSTRAP_SERVER is required}"
RF="${TOPIC_REPLICATION_FACTOR:-1}"
MIN_ISR="${TOPIC_MIN_INSYNC_REPLICAS:-1}"
BIN=/opt/kafka/bin

DAY_MS=86400000
SEVEN_DAYS_MS=$((7 * DAY_MS))
THIRTY_DAYS_MS=$((30 * DAY_MS))
HOUR_MS=3600000

# create_topic NAME PARTITIONS CONFIG...
#   CONFIG entries are key=value pairs, e.g. cleanup.policy=delete
create_topic() {
  local name="$1" partitions="$2"
  shift 2
  local configs=("min.insync.replicas=${MIN_ISR}" "$@")

  local create_args=()
  for config in "${configs[@]}"; do create_args+=(--config "$config"); done

  "$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$name" --partitions "$partitions" --replication-factor "$RF" "${create_args[@]}" > /dev/null

  # --if-not-exists ignores --config for a topic that already exists, so apply settings explicitly.
  # Settings can change at any time. The partition count cannot shrink, and growing it moves keys
  # to other partitions, so this script never changes it.
  local joined
  joined="$(IFS=,; echo "${configs[*]}")"
  "$BIN/kafka-configs.sh" --bootstrap-server "$BOOTSTRAP" --alter \
    --entity-type topics --entity-name "$name" --add-config "$joined" > /dev/null

  echo "  ok  ${name}  (partitions=${partitions}, rf=${RF}, ${joined})"
}

# Every Kafka CLI call starts a JVM (about 1.5 s), so topics are processed 6 at a time.
PARALLEL=6
pids=()
failed=0

wait_for_batch() {
  for pid in "${pids[@]}"; do wait "$pid" || failed=1; done
  pids=()
}

# Same arguments as create_topic, but runs in the background.
topic() {
  create_topic "$@" &
  pids+=("$!")
  if (( ${#pids[@]} >= PARALLEL )); then wait_for_batch; fi
}

echo "Creating topics on ${BOOTSTRAP} (replication factor ${RF}, min.insync.replicas ${MIN_ISR})"

# --- Main topics -------------------------------------------------------------------------------
# products.events holds full product snapshots keyed by productId, so compaction is safe:
# keeping the latest snapshot per product is enough to rebuild any projection.
topic products.events 3 \
  cleanup.policy=compact min.compaction.lag.ms=${HOUR_MS} segment.ms=${HOUR_MS}

# Every message on these topics is a separate fact or request, so all of them are kept for 7 days.
topic orders.events 3 cleanup.policy=delete retention.ms=${SEVEN_DAYS_MS}
topic inventory.commands 3 cleanup.policy=delete retention.ms=${SEVEN_DAYS_MS}
topic inventory.events 3 cleanup.policy=delete retention.ms=${SEVEN_DAYS_MS}
topic payments.commands 3 cleanup.policy=delete retention.ms=${SEVEN_DAYS_MS}
topic payments.events 3 cleanup.policy=delete retention.ms=${SEVEN_DAYS_MS}

# --- Retry and dead-letter topics, per consumer group (used from Phase 8) -----------------------
CONSUMER_GROUPS=(
  order-service.saga
  order-service.product-projection
  inventory-service.commands
  inventory-service.product-catalog
  payment-service.commands
  notification-service.order-events
)

for group in "${CONSUMER_GROUPS[@]}"; do
  topic "${group}.retry.1" 3 cleanup.policy=delete retention.ms=${SEVEN_DAYS_MS}
  topic "${group}.retry.2" 3 cleanup.policy=delete retention.ms=${SEVEN_DAYS_MS}
  # 1 partition: little traffic, easy to browse. 30 days: a person needs time to react.
  topic "${group}.dlt" 1 cleanup.policy=delete retention.ms=${THIRTY_DAYS_MS}
done

wait_for_batch
if (( failed )); then
  echo "Some topics FAILED, see the errors above." >&2
  exit 1
fi
echo "Done."
