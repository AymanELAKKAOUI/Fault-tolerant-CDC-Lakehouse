#!/bin/sh
# One-shot (service kafka-init): creates every topic explicitly (auto-creation is off).
# All topics: replication factor 3, min.insync.replicas 2 (DDIA ch. 6). Partition counts: DDIA ch. 7.
set -e
K=/opt/kafka/bin/kafka-topics.sh
WEEK=604800000

create() {  # create <topic> <partitions> [--config k=v ...]
  name="$1"; parts="$2"; shift 2
  until $K --bootstrap-server "$BOOTSTRAP" --create --if-not-exists --topic "$name" \
        --partitions "$parts" --replication-factor 3 --config min.insync.replicas=2 "$@"; do
    echo "retrying $name in 3 s"; sleep 3
  done
}

# CDC topics: one per table, keyed by primary key.
# Retention: 6 hours and at most 128 MB per partition (32 MB segments), so the brokers fit on a laptop disk.
# Bronze is the long-term copy of every event; with 7 days (WEEK) Bronze could be rebuilt by replay,
# but the snapshot alone took ~3.4 GB per broker in JSON-with-schema encoding (see report, limitations).
CDC_LIMITS="--config retention.ms=21600000 --config retention.bytes=134217728 --config segment.bytes=33554432"
for t in customers products orders order_items; do
  create "shop.public.$t" 3 $CDC_LIMITS
done
create shop.public.page_views 6 $CDC_LIMITS
create __debezium-heartbeat.shop 1 --config retention.ms=86400000

# Iceberg sink coordination (exactly-once commits)
create control-iceberg 1

# Kafka Connect cluster state (compacted)
create connect-configs 1 --config cleanup.policy=compact
create connect-offsets 25 --config cleanup.policy=compact
create connect-status 5 --config cleanup.policy=compact

$K --bootstrap-server "$BOOTSTRAP" --describe --topic shop.public.orders
echo "topics ready"
