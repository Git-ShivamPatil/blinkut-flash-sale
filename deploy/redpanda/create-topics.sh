#!/bin/sh
# Creates the event topics once Redpanda is healthy. Safe to re-run.
#
# Every topic is keyed by "<store_id>:<product_id>", so all events for one
# product land in one partition and are consumed in order.
# Retention is kept long so read models can be rebuilt by replaying from
# offset 0; size caps keep the disk bounded.
set -eu

BROKERS="${REDPANDA_BROKERS:-redpanda:9092}"
ADMIN="${REDPANDA_ADMIN:-redpanda:9644}"
RPK="rpk -X brokers=${BROKERS} -X admin.hosts=${ADMIN}"

until $RPK cluster health 2>/dev/null | grep -q 'Healthy:.*true'; do
  echo "waiting for redpanda..."
  sleep 1
done

# Topics are created on purpose, never by a typo in a producer.
$RPK cluster config set auto_create_topics_enabled false
# A restarted consumer should resume at once, not wait for more members.
$RPK cluster config set group_initial_rebalance_delay 0

create() {
  topic="$1"; partitions="$2"; shift 2
  if $RPK topic describe "$topic" >/dev/null 2>&1; then
    echo "topic $topic exists"
  else
    $RPK topic create "$topic" -p "$partitions" -r 1 "$@"
  fi
}

# Event streams: unlimited time, capped at 1 GiB per partition.
create inventory.events.v1 12 -c retention.ms=-1 -c retention.bytes=1073741824
create order.events.v1 12 -c retention.ms=-1 -c retention.bytes=1073741824

# Dead-letter topics: one partition, kept 30 days.
create inventory.events.v1.dlq 1 -c retention.ms=2592000000
create order.events.v1.dlq 1 -c retention.ms=2592000000

$RPK topic list
