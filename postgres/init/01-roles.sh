#!/bin/bash
# Runs once, when pg1 initialises the cluster. Standbys copy the result through pg_basebackup.
set -e
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
  CREATE ROLE replicator WITH REPLICATION LOGIN PASSWORD '${REPLICATOR_PASSWORD}';
  CREATE ROLE debezium   WITH REPLICATION LOGIN PASSWORD '${DEBEZIUM_PASSWORD}';
EOSQL
