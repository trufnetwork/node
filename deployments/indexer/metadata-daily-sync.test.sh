#!/usr/bin/env bash
# Tests metadata-daily-sync.sh without docker, a database, or the network.
# A stub `docker` on PATH records every call and fails on the calls a case names.
#
# Usage: ./metadata-daily-sync.test.sh
set -euo pipefail
cd "$(dirname "$0")"

SCRIPT=$PWD/metadata-daily-sync.sh
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

secret='postgresql://trufscan_user:s3kr3t@trufscan.example:5432/trufscan'
calls=$work/calls
counter=$work/counter
fail_on=$work/fail_on
cleanups=$work/cleanups
envdump=$work/envdump
lockheld=$work/lockheld
bin=$work/bin

fail() { echo "FAIL: $1"; exit 1; }

# --- fixtures ---------------------------------------------------------------

mkdir -p "$bin" "$work/indexer"
: >"$work/indexer/kwil-indexer"
chmod 755 "$work/indexer/kwil-indexer"

cat >"$bin/docker" <<'STUB'
#!/bin/sh
set -eu
if [ "${1:-}" = rm ]; then
	printf '%s\n' "$*" >>"$CLEANUPS"
	exit 0
fi
if [ -n "${ENVDUMP:-}" ]; then
	printf '%s\n' "${TRUFSCAN_PG-}" >>"$ENVDUMP"
fi
if (: >&9) 2>/dev/null; then
	echo "$*" >>"$LOCKHELD"
fi
n=0
[ -f "$COUNTER" ] && n=$(cat "$COUNTER")
n=$((n + 1))
printf '%s' "$n" >"$COUNTER"
{
	printf '=== call %s\n' "$n"
	for a in "$@"; do printf '%s\n' "$a"; done
} >>"$CALLS"
if [ -f "$FAIL_ON" ]; then
	while IFS= read -r f; do
		[ "$f" = "$n" ] && exit 1
	done <"$FAIL_ON"
fi
exit 0
STUB
chmod 755 "$bin/docker"

setup() {
	mkdir -p "$work/indexer"
	: >"$work/indexer/kwil-indexer"
	chmod 755 "$work/indexer/kwil-indexer"
	printf 'TRUFSCAN_PG=%s\n' "$secret" >"$work/trufscan-source.env"
	printf 'NODE_RPC_ENDPOINT=http://172.31.6.128:8484\n' >"$work/indexer.env"
	: >"$calls"
	: >"$cleanups"
	: >"$envdump"
	: >"$lockheld"
	rm -f "$counter" "$fail_on"
}

run() {
	PATH="$bin:$PATH" \
		CALLS="$calls" COUNTER="$counter" FAIL_ON="$fail_on" CLEANUPS="$cleanups" ENVDUMP="$envdump" LOCKHELD="$lockheld" \
		INDEXER_DIR="$work/indexer" \
		TRUFSCAN_ENV_FILE="$work/trufscan-source.env" \
		INDEXER_ENV_FILE="$work/indexer.env" \
		INDEXER_BINARY="$work/indexer/kwil-indexer" \
		LOCK_FILE="$work/lock" \
		RETRY_DELAY=0 \
		NODE_RPC_ENDPOINT="${NODE_RPC_ENDPOINT-}" \
		INDEXER_PG_CONN="${INDEXER_PG_CONN-}" \
		bash "$SCRIPT" "$@"
}

count_calls() {
	local c
	c=$(grep -c '^=== call ' "$calls" 2>/dev/null || true)
	echo "${c:-0}"
}
assert_has() { grep -qF -- "$1" "$calls" || fail "docker args lack: $1"; }
assert_not_has() { if grep -qF -- "$1" "$calls"; then fail "docker args hold: $1"; fi; }
assert_line() { grep -qxF -- "$1" "$calls" || fail "docker args lack the line: $1"; }

# --- cases ------------------------------------------------------------------

setup
if ! run >"$work/out" 2>"$work/err"; then
	fail "happy path exited non-zero: $(cat "$work/err")"
fi
[ "$(count_calls)" -eq 2 ] || fail "happy path expected 2 calls, got $(count_calls)"
assert_has "--memory=768m"
assert_has "GOMEMLIMIT=600MiB"
assert_line "metadata-sync"
assert_has "http://172.31.6.128:8484"
# The copy step: its own bigger container, the DSNs through the environment
# (value-less -e, so no secret is on argv), and the subcommand.
assert_has "--memory=1536m"
assert_has "GOMEMLIMIT=1300MiB"
assert_line "TRUFSCAN_PG"
assert_line "INDEXER_PG_CONN"
assert_not_has "--env-file"
assert_line 'exec /app/kwil-indexer curated-copy --refuse-empty --source-pg "$TRUFSCAN_PG" --pg-conn "$INDEXER_PG_CONN"'
assert_has "postgresql://postgres:postgres@indexer-postgres:5432/indexer?sslmode=disable"
# The copy is the last docker run; it carries the indexer DSN in the environment,
# not on host argv, and the leftover-container cleanup ran before the sync.
copy_call=$(awk '/^=== call /{buf=""} {buf=buf $0 "\n"} END{printf "%s", buf}' "$calls")
if printf '%s' "$copy_call" | grep -qF 'postgresql://postgres:postgres@indexer-postgres:5432/indexer?sslmode=disable'; then
	fail "the copy put the indexer DSN on host argv"
fi
if ! printf '%s' "$copy_call" | grep -qxF 'INDEXER_PG_CONN'; then
	fail "the copy did not pass INDEXER_PG_CONN without its value"
fi
if ! grep -qF 'rm -f tn-metadata-sync tn-curated-copy' "$cleanups"; then
	fail "it did not remove leftover containers before starting"
fi
# A container that outlives a timeout must not hold the lock, or ExecStopPost
# leaves it running.
[ ! -s "$lockheld" ] || fail "docker run inherited the lock: $(cat "$lockheld")"

# Retry once: the first sync fails, the second and the copy succeed.
setup
printf '1\n' >"$fail_on"
if ! run >"$work/out" 2>"$work/err"; then
	fail "retry recovery exited non-zero: $(cat "$work/err")"
fi
[ "$(count_calls)" -eq 3 ] || fail "retry recovery expected 3 calls, got $(count_calls)"
[ "$(grep -cF 'curated-copy --refuse-empty' "$calls")" -eq 1 ] || fail "retry recovery did not run the copy exactly once"

# Sync fails twice: non-zero, and the copy never runs.
setup
printf '1\n2\n' >"$fail_on"
if run >"$work/out" 2>"$work/err"; then
	fail "it passed while sync failed twice"
fi
[ "$(count_calls)" -eq 2 ] || fail "sync-fails-twice expected 2 calls, got $(count_calls)"
assert_not_has "curated-copy --refuse-empty"

# The copy fails once: it runs again, and the sync does not.
setup
printf '2\n' >"$fail_on"
if ! run >"$work/out" 2>"$work/err"; then
	fail "copy retry exited non-zero: $(cat "$work/err")"
fi
[ "$(count_calls)" -eq 3 ] || fail "copy retry expected 3 calls, got $(count_calls)"
[ "$(grep -cF 'curated-copy --refuse-empty' "$calls")" -eq 2 ] || fail "copy retry did not run the copy twice"

# The copy fails twice: non-zero.
setup
printf '2\n3\n' >"$fail_on"
if run >"$work/out" 2>"$work/err"; then
	fail "it passed while the copy failed twice"
fi
[ "$(count_calls)" -eq 3 ] || fail "copy-fails-twice expected 3 calls, got $(count_calls)"

# Another run holds the lock: non-zero, and that run's containers stay.
setup
exec 8>"$work/lock"
flock -n 8 || fail "the test could not take the lock"
if run >"$work/out" 2>"$work/err"; then
	fail "it passed while another run held the lock"
fi
exec 8>&-
[ "$(count_calls)" -eq 0 ] || fail "docker ran while another run held the lock"
[ ! -s "$cleanups" ] || fail "it removed the containers of the run that held the lock"

# A missing source env file stops before docker runs.
setup
rm -f "$work/trufscan-source.env"
if run >"$work/out" 2>"$work/err"; then
	fail "it passed without the trufscan env file"
fi
[ "$(count_calls)" -eq 0 ] || fail "docker ran without the source env file"

# An empty TRUFSCAN_PG stops before docker runs.
setup
printf 'TRUFSCAN_PG=\n' >"$work/trufscan-source.env"
if run >"$work/out" 2>"$work/err"; then
	fail "it passed with an empty TRUFSCAN_PG"
fi
[ "$(count_calls)" -eq 0 ] || fail "docker ran with an empty source secret"

# The source secret never reaches the host's stdout, stderr, or docker argv.
setup
run >"$work/out" 2>"$work/err" || fail "leak-check run failed"
for f in "$calls" "$work/out" "$work/err" "$cleanups"; do
	if grep -qF -- "$secret" "$f"; then
		fail "the source secret leaked into $f"
	fi
done

# The .env names the node endpoint, and it reaches metadata-sync unchanged.
setup
printf 'NODE_RPC_ENDPOINT=http://172.31.6.128:8484\n' >"$work/indexer.env"
run >"$work/out" 2>"$work/err" || fail "endpoint run failed"
assert_has "http://172.31.6.128:8484"

# An explicit endpoint on the environment wins over the file.
setup
if ! NODE_RPC_ENDPOINT=http://explicit.example:8484 run >"$work/out" 2>"$work/err"; then
	fail "explicit-endpoint run failed: $(cat "$work/err")"
fi
assert_has "http://explicit.example:8484"
assert_not_has "http://172.31.6.128:8484"

# A DSN carrying `&` (a Neon-style query string) survives unquoted, quoted, and
# reaches the copy container byte-for-byte, never on argv.
tricky='postgresql://user:secret@host:5432/db?sslmode=require&channel_binding=require'
for form in unquoted double single; do
	setup
	case $form in
	unquoted) printf 'TRUFSCAN_PG=%s\n' "$tricky" >"$work/trufscan-source.env" ;;
	double) printf 'TRUFSCAN_PG="%s"\n' "$tricky" >"$work/trufscan-source.env" ;;
	single) printf "TRUFSCAN_PG='%s'\n" "$tricky" >"$work/trufscan-source.env" ;;
	esac
	if ! run >"$work/out" 2>"$work/err"; then
		fail "$form & DSN run failed: $(cat "$work/err")"
	fi
	if ! grep -qxF -- "$tricky" "$envdump"; then
		fail "$form & DSN did not reach the copy container intact"
	fi
	if grep -qxF -- "$tricky" "$calls"; then
		fail "$form & DSN leaked onto the host argv"
	fi
done

# A dollar sign in the password is not expanded, and a CRLF file is read cleanly.
dollar='postgresql://user:p$sswd@host:5432/db?sslmode=require'
setup
printf 'TRUFSCAN_PG=%s\r\n' "$dollar" >"$work/trufscan-source.env"
if ! run >"$work/out" 2>"$work/err"; then
	fail "dollar/CRLF DSN run failed: $(cat "$work/err")"
fi
if ! grep -qxF -- "$dollar" "$envdump"; then
	fail "the dollar sign in the password was expanded or the CRLF was not stripped"
fi

# The unit removes containers only when the script's own lock is free.
lock=$(sed -n 's/^LOCK_FILE=${LOCK_FILE:-\(.*\)}$/\1/p' "$SCRIPT")
[ -n "$lock" ] || fail "the script names no default lock"
grep -qF "ExecStopPost=-/usr/bin/flock -n $lock /usr/bin/docker rm -f tn-metadata-sync tn-curated-copy" tn-metadata-sync.service ||
	fail "ExecStopPost does not check the script's lock"

# systemd older than 228, as on the main server, refuses a time zone here.
for timer in tn-metadata-sync.timer ../indexer-standby/tn-metadata-sync.timer; do
	grep -qxE 'OnCalendar=\*-\*-\* [0-9]{2}:[0-9]{2}:[0-9]{2}' "$timer" || fail "$timer has a time the main server refuses"
done

echo "ok"
