#!/usr/bin/env bash
set -eu

probe_dir=$(cd "$(dirname "$0")" && pwd)
export PGHOST=${PGHOST:-127.0.0.1}
export PGPORT=${PGPORT:-59799}
export PGUSER=${PGUSER:-reshke}

psql -X -v ON_ERROR_STOP=1 -d postgres \
	-f "$probe_dir/multixact-valid-members-setup.sql"

PGAPPNAME=mx-key-share psql -X -v ON_ERROR_STOP=1 -d postgres \
	-f "$probe_dir/multixact-valid-members-key-share.sql" \
	>"$probe_dir/multixact-valid-members-key-share.out" 2>&1 &
key_share_pid=$!

PGAPPNAME=mx-share psql -X -v ON_ERROR_STOP=1 -d postgres \
	-f "$probe_dir/multixact-valid-members-share.sql" \
	>"$probe_dir/multixact-valid-members-share.out" 2>&1 &
share_pid=$!

trap 'kill "$key_share_pid" "$share_pid" 2>/dev/null || true; wait "$key_share_pid" || true; wait "$share_pid" || true' EXIT

for attempt in {1..100}; do
	active=$(psql -X -At -d postgres -c \
		"SELECT count(*) FROM pg_stat_activity WHERE application_name IN ('mx-key-share', 'mx-share') AND state = 'active'")
	if [ "$active" -eq 2 ]; then
		break
	fi
	sleep 0.1
done

psql -X -v ON_ERROR_STOP=1 -d postgres -c \
	"SELECT xmin, xmax FROM mx_valid_members_probe.locked WHERE id = 1" \
	>"$probe_dir/multixact-valid-members-xmax.out" 2>&1

PGUSER=mx_valid_members_reader psql -X -v ON_ERROR_STOP=1 -d postgres \
	-f "$probe_dir/multixact-valid-members-read.sql" \
	>"$probe_dir/multixact-valid-members-read.out" 2>&1

kill "$key_share_pid" "$share_pid" 2>/dev/null || true
wait "$key_share_pid" || true
wait "$share_pid" || true
trap - EXIT

psql -X -v ON_ERROR_STOP=1 -d postgres \
	-f "$probe_dir/multixact-valid-members-cleanup.sql"
