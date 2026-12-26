#!/usr/bin/env bash
# Entry point shared by pg1, pg2 and pg3.
# On the first start (empty data directory) a node looks for a running primary among PG_NODES:
#   - found      -> clone it with pg_basebackup and start as a streaming standby
#   - not found  -> initialise a new cluster, but only on the node with PG_BOOTSTRAP=true (pg1)
# This is also how a fenced old primary is rebuilt after a failover (ddia/pg_rebuild.ps1).
set -euo pipefail
PGDATA="${PGDATA:-/var/lib/postgresql/data}"

find_primary() {
  local h
  for h in ${PG_NODES//,/ }; do
    [ "$h" = "$NODE_NAME" ] && continue
    if PGPASSWORD="$POSTGRES_PASSWORD" PGCONNECT_TIMEOUT=3 \
       psql -h "$h" -U postgres -d postgres -tAc "select not pg_is_in_recovery()" 2>/dev/null | grep -qx t; then
      echo "$h"
      return 0
    fi
  done
  return 1
}

if [ ! -s "$PGDATA/PG_VERSION" ]; then
  if primary="$(find_primary)"; then
    slot="${NODE_NAME}_slot"
    echo "[$NODE_NAME] empty data directory; primary is $primary: cloning it as a standby (slot $slot)"
    PGPASSWORD="$POSTGRES_PASSWORD" psql -h "$primary" -U postgres -d postgres -v ON_ERROR_STOP=1 -tAc \
      "select pg_create_physical_replication_slot('$slot') where not exists (select 1 from pg_replication_slots where slot_name = '$slot')" >/dev/null
    mkdir -p "$PGDATA"
    chown postgres:postgres "$PGDATA"
    chmod 700 "$PGDATA"
    gosu postgres env PGPASSWORD="$REPLICATOR_PASSWORD" \
      pg_basebackup -h "$primary" -U replicator -D "$PGDATA" -X stream -S "$slot" -R --progress
    # Later lines in postgresql.auto.conf win. The host list plus target_session_attrs=read-write
    # lets this standby find whichever node is primary after a failover.
    cat >> "$PGDATA/postgresql.auto.conf" <<EOF
primary_conninfo = 'host=${PG_NODES} port=5432 user=replicator password=${REPLICATOR_PASSWORD} application_name=${NODE_NAME} dbname=shop target_session_attrs=read-write'
primary_slot_name = '${slot}'
EOF
    chown postgres:postgres "$PGDATA/postgresql.auto.conf"
  elif [ "${PG_BOOTSTRAP:-false}" = "true" ]; then
    echo "[$NODE_NAME] no running primary found: initialising a new cluster as the primary"
  else
    echo "[$NODE_NAME] no primary reachable yet; retrying in 5 s"
    sleep 5
    exec bash "$0" "$@"
  fi
fi

exec docker-entrypoint.sh "$@"
