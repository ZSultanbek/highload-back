#!/bin/bash
# Standby bootstrap. On first boot the data dir is empty, so we clone the
# primary with pg_basebackup (-R writes standby.signal + primary_conninfo, so
# the node comes up as a streaming hot standby). On later boots the data dir is
# already a standby, so we skip straight to starting Postgres.
set -euo pipefail

# PG18 image sets PGDATA to a version-specific subdir (e.g.
# /var/lib/postgresql/18/docker) under the /var/lib/postgresql mount.
PGDATA="${PGDATA:-/var/lib/postgresql/18/docker}"
mkdir -p "$PGDATA"

if [ ! -s "$PGDATA/PG_VERSION" ]; then
	echo "sis3-replica: empty data dir -> base-backing up from ${PRIMARY_HOST}:${PRIMARY_PORT}"

	until pg_isready -h "$PRIMARY_HOST" -p "$PRIMARY_PORT" -U "$REPL_USER"; do
		echo "sis3-replica: waiting for primary..."
		sleep 2
	done

	rm -rf "${PGDATA:?}/"* || true

	# -R  : write standby.signal + primary_conninfo for streaming
	# -Xs : stream WAL during the backup so the clone is consistent
	# -C --slot : create + use a physical replication slot so the primary keeps
	#             WAL the standby still needs
	PGPASSWORD="$REPL_PASSWORD" pg_basebackup \
		-h "$PRIMARY_HOST" -p "$PRIMARY_PORT" -U "$REPL_USER" \
		-D "$PGDATA" -Fp -Xs -R -P -C --slot=sis3_replica

	chmod 0700 "$PGDATA"
	echo "sis3-replica: base backup complete"
fi

# Hand off to the stock entrypoint (drops privileges to postgres, applies the
# `command:` flags, starts the standby).
exec docker-entrypoint.sh "$@"
