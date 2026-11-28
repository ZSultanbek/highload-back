#!/bin/bash
# Runs once, during the primary's initdb phase (official postgres image runs
# every *.sh in /docker-entrypoint-initdb.d before the server goes live).
#
# It (1) creates the replication role the standby will log in as, and
# (2) opens pg_hba.conf so that role can start replication from the docker
# network. Everything else (wal_level, max_wal_senders) is set as -c flags in
# docker-compose.yml.
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-SQL
	CREATE ROLE ${REPL_USER} WITH REPLICATION LOGIN PASSWORD '${REPL_PASSWORD}';
SQL

# Allow the replication connection (and ordinary connections) from the whole
# docker subnet. scram-sha-256 is the PG18 default; the standby authenticates
# with REPL_PASSWORD.
cat >> "$PGDATA/pg_hba.conf" <<-HBA
	# --- SIS#3 streaming replication ---
	host    replication    ${REPL_USER}    all    scram-sha-256
	host    all            all             all    scram-sha-256
HBA

echo "sis3: replication role '${REPL_USER}' created and pg_hba opened"
