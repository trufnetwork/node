#!/usr/bin/env bash
# Refreshes the mainnet stream metadata once a day, outside `serve`.
#
# It runs `kwil-indexer metadata-sync` and then `kwil-indexer curated-copy
# --refuse-empty`, each in its own memory-capped, ephemeral container, so an
# out-of-memory sync or copy can never take `indexer-api` down. Each step is
# retried once: the sync stops when the chain changes between its two reads, and
# without the copy the day's new streams stay listed without names. The copy runs
# only after a sync that worked. A step that fails twice exits non-zero so the
# systemd unit goes red and an alert can hook onto it.
#
# A timer runs this once a day on each indexer server, at staggered hours, so
# the two never read trufscan's database at the same time. See
# tn-metadata-sync.service and tn-metadata-sync.timer.
#
# Values come from the host, never from this file:
#   - TRUFSCAN_PG in $TRUFSCAN_ENV_FILE (root-only, read-only tables, no emails)
#   - NODE_RPC_ENDPOINT in $INDEXER_ENV_FILE, the local node (never the gateway)
#
# Install on the indexer server, from this directory:
#   sudo install -m 755 metadata-daily-sync.sh /usr/local/bin/tn-metadata-sync
#   sudo install -m 644 tn-metadata-sync.service tn-metadata-sync.timer /etc/systemd/system/
#   sudo systemctl daemon-reload && sudo systemctl enable --now tn-metadata-sync.timer
set -euo pipefail

INDEXER_DIR=${INDEXER_DIR:-/home/ec2-user/indexer}
TRUFSCAN_ENV_FILE=${TRUFSCAN_ENV_FILE:-$INDEXER_DIR/trufscan-source.env}
INDEXER_ENV_FILE=${INDEXER_ENV_FILE:-$INDEXER_DIR/.env}
INDEXER_IMAGE=${INDEXER_IMAGE:-indexer-indexer}
INDEXER_BINARY=${INDEXER_BINARY:-$INDEXER_DIR/kwil-indexer}
DOCKER_NETWORK=${DOCKER_NETWORK:-tn-network}
RETRY_DELAY=${RETRY_DELAY:-180}
LOCK_FILE=${LOCK_FILE:-/run/tn-metadata-sync.lock}
DEFAULT_NODE_RPC=${DEFAULT_NODE_RPC:-http://node-1.infra.truf.network:8484}
DEFAULT_INDEXER_PG=${DEFAULT_INDEXER_PG:-postgresql://postgres:postgres@indexer-postgres:5432/indexer?sslmode=disable}

# Explicit overrides on the command environment win over the files below.
node_rpc_override=${NODE_RPC_ENDPOINT:-}
pg_conn_override=${INDEXER_PG_CONN:-}

if [ ! -r "$TRUFSCAN_ENV_FILE" ]; then
	echo "cannot read $TRUFSCAN_ENV_FILE" >&2
	exit 1
fi

# One run at a time. A manual run and the timer at once would need about twice
# the memory and can take the host down.
exec 9>"$LOCK_FILE"
if ! flock -n 9; then
	echo "tn-metadata-sync is already running" >&2
	exit 1
fi

# Read a KEY=VALUE file without evaluating it, so a DSN containing `&`, `$`,
# `;` or surrounding quotes survives intact. Sourcing with `.` would treat `&`
# as a background operator and expand `$`; Docker's `--env-file` keeps any
# surrounding quotes. Only the keys this job needs are taken; the rest is
# ignored.
read_env_file() {
	local file=$1 line key val
	while IFS= read -r line || [ -n "$line" ]; do
		line=${line%$'\r'}
		[[ $line =~ ^[[:space:]]*(#|$) ]] && continue
		line=${line#export }
		[[ $line == *=* ]] || continue
		key=${line%%=*}
		key=${key#"${key%%[![:space:]]*}"}
		key=${key%"${key##*[![:space:]]}"}
		val=${line#*=}
		if [[ $val == \"*\" && ${#val} -ge 2 ]]; then
			val=${val#\"}
			val=${val%\"}
		elif [[ $val == \'*\' && ${#val} -ge 2 ]]; then
			val=${val#\'}
			val=${val%\'}
		fi
		case "$key" in
		TRUFSCAN_PG) TRUFSCAN_PG=$val ;;
		INDEXER_PG_CONN) INDEXER_PG_CONN=$val ;;
		NODE_RPC_ENDPOINT) NODE_RPC_ENDPOINT=$val ;;
		esac
	done <"$file"
}

# The compose project's .env names this server's node; it is optional.
if [ -r "$INDEXER_ENV_FILE" ]; then
	read_env_file "$INDEXER_ENV_FILE"
fi
# trufscan-source.env holds TRUFSCAN_PG (and may name INDEXER_PG_CONN).
read_env_file "$TRUFSCAN_ENV_FILE"

NODE_RPC_ENDPOINT=${node_rpc_override:-${NODE_RPC_ENDPOINT:-$DEFAULT_NODE_RPC}}
INDEXER_PG_CONN=${pg_conn_override:-${INDEXER_PG_CONN:-$DEFAULT_INDEXER_PG}}

if [ -z "${TRUFSCAN_PG:-}" ]; then
	echo "$TRUFSCAN_ENV_FILE names no TRUFSCAN_PG" >&2
	exit 1
fi
if [ -z "$NODE_RPC_ENDPOINT" ]; then
	echo "no NODE_RPC_ENDPOINT" >&2
	exit 1
fi
if [ "${SKIP_BINARY_CHECK:-0}" != 1 ] && [ ! -x "$INDEXER_BINARY" ]; then
	echo "$INDEXER_BINARY is not executable" >&2
	exit 1
fi

# systemd can kill this script on TimeoutStartSec while its `docker run` child
# keeps the named container alive. Now that this run holds the lock, remove any
# container a dead run left behind; a live run holds the lock, so this never
# touches one that is still working.
docker rm -f tn-metadata-sync tn-curated-copy >/dev/null 2>&1 || true

# The containers and the sleep below are started with the lock closed (`9>&-`).
# After a timeout they can outlive this script, and a lock they still held would
# stop ExecStopPost in tn-metadata-sync.service from removing the container.

# The image's entrypoint runs `kwil-indexer run`, so name the binary directly.
sync_once() {
	docker run --rm \
		--name tn-metadata-sync \
		--network "$DOCKER_NETWORK" \
		--memory=768m \
		-e GOMEMLIMIT=600MiB \
		-e TZ=UTC \
		-v "${INDEXER_BINARY}:/app/kwil-indexer:ro" \
		--entrypoint /app/kwil-indexer \
		"$INDEXER_IMAGE" \
		metadata-sync \
		--rpc-endpoint "$NODE_RPC_ENDPOINT" \
		--pg-conn "$INDEXER_PG_CONN" 9>&-
}

# Both DSNs reach the container through its environment (`-e` with no value), not
# through the arguments of `docker run`, and no shell parses them again, so a DSN
# with `&` or quotes arrives byte-for-byte intact.
copy_once() {
	docker run --rm \
		--name tn-curated-copy \
		--network "$DOCKER_NETWORK" \
		--memory=1536m \
		-e GOMEMLIMIT=1300MiB \
		-e TZ=UTC \
		-e TRUFSCAN_PG \
		-e INDEXER_PG_CONN \
		-v "${INDEXER_BINARY}:/app/kwil-indexer:ro" \
		--entrypoint /bin/sh \
		"$INDEXER_IMAGE" \
		-c 'exec /app/kwil-indexer curated-copy --refuse-empty --source-pg "$TRUFSCAN_PG" --pg-conn "$INDEXER_PG_CONN"' 9>&-
}

# Runs a step, and once more after RETRY_DELAY when it fails.
with_retry() {
	local name=$1 step=$2
	"$step" && return
	echo "$name failed on attempt 1; retrying in ${RETRY_DELAY}s" >&2
	sleep "$RETRY_DELAY" 9>&-
	"$step"
}

if ! with_retry metadata-sync sync_once; then
	echo "metadata-sync failed twice; not running curated-copy" >&2
	exit 1
fi

# For the value-less `-e` in copy_once. The sync has no use for trufscan's address.
export TRUFSCAN_PG INDEXER_PG_CONN
if ! with_retry curated-copy copy_once; then
	echo "curated-copy failed twice" >&2
	exit 1
fi
