#!/usr/bin/env bash
# One-shot (service pg-setup): once both standbys stream, switch the primary to quorum commit
# and make logical decoding (Debezium) wait for the standbys' physical slots.
set -euo pipefail
q() { psql -h "$1" -U postgres -d shop -v ON_ERROR_STOP=1 -tAc "$2"; }

primary=""
for _ in $(seq 1 60); do
  for h in pg1 pg2 pg3; do
    if [ "$(q "$h" 'select not pg_is_in_recovery()' 2>/dev/null || true)" = "t" ]; then primary="$h"; break 2; fi
  done
  sleep 2
done
[ -n "$primary" ] || { echo "no primary found"; exit 1; }
echo "primary: $primary"

for _ in $(seq 1 90); do
  n="$(q "$primary" "select count(*) from pg_stat_replication where state = 'streaming'")"
  [ "$n" -ge 2 ] && break
  echo "waiting for 2 streaming standbys (now $n)"
  sleep 2
done

slots="$(q "$primary" "select coalesce(string_agg(slot_name, ','), '') from pg_replication_slots where slot_type = 'physical'")"
q "$primary" "alter system set synchronous_standby_names = 'ANY 1 (pg1, pg2, pg3)'"
[ -n "$slots" ] && q "$primary" "alter system set synchronized_standby_slots = '$slots'"
q "$primary" "select pg_reload_conf()" >/dev/null
sleep 1
echo "replication on $primary:"
psql -h "$primary" -U postgres -d shop -c "select application_name, state, sync_state, replay_lag from pg_stat_replication"
psql -h "$primary" -U postgres -d shop -c "show synchronous_standby_names" -c "show synchronized_standby_slots"
