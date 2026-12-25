#!/usr/bin/env bash
# Tests leader-action-alert.sh with a fake Telegram server and fake psql and
# logger commands. Needs bash, python3 and curl.
#
# With PG_TEST_CONTAINER set to a running Postgres container, it also runs the
# SQL there, in its own database leader_alert_test:
#   docker run -d --rm --name alert-pg -e POSTGRES_HOST_AUTH_METHOD=trust postgres:16
#   PG_TEST_CONTAINER=alert-pg ./leader-action-alert.test.sh
#
# Usage: ./leader-action-alert.test.sh
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
script=$here/leader-action-alert.sh
tmp=$(mktemp -d)
trap 'kill "$server" 2>/dev/null || true; rm -rf "$tmp"' EXIT
mkdir -p "$tmp/bin"

exec 3< <(exec python3 -I - "$tmp" <<'EOF'
import http.server, os, sys, urllib.parse
d = sys.argv[1]
class Fake(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass
    def do_POST(self):
        form = urllib.parse.parse_qs(self.rfile.read(int(self.headers.get('content-length', 0))).decode())
        code = 200
        if os.path.exists(os.path.join(d, 'telegram-down')):
            code = 502
        elif len(form['text'][0]) > 4096:
            code = 400
        else:
            with open(os.path.join(d, 'sent'), 'a') as f:
                f.write(('[silent] ' if 'disable_notification' in form else '') + form['text'][0] + '\n')
        self.send_response(code)
        self.send_header('content-length', '0')
        self.end_headers()
server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Fake)
print(server.server_address[1], flush=True)
server.serve_forever()
EOF
)
server=$!
read -r port <&3

cat >"$tmp/bin/psql" <<'EOF'
#!/bin/sh
# psql answers with $FAKE_DIR/calls to a query on transactions and with
# $FAKE_DIR/newest to any other, and fails when that file is missing. It keeps
# its arguments, its session options and the last query on transactions.
printf '%s\n' "$*" >"$FAKE_DIR/psql-args"
printf '%s\n' "$PGOPTIONS" >"$FAKE_DIR/psql-options"
sql=$(cat)
case $sql in
*transactions*) printf '%s\n' "$sql" >"$FAKE_DIR/calls-sql"; cat "$FAKE_DIR/calls" ;;
*) cat "$FAKE_DIR/newest" ;;
esac
EOF
cat >"$tmp/bin/logger" <<'EOF'
#!/bin/sh
# logger appends the message, its last argument, to $FAKE_DIR/journal.
for a; do :; done
printf '%s\n' "$a" >>"$FAKE_DIR/journal"
EOF
chmod +x "$tmp/bin/psql" "$tmp/bin/logger"

t0=$(date -u -d '2026-01-05 09:00' +%s)
fails=0 status=0 case_dir=""

# new_case SETTING...: a fresh state directory and settings file.
new_case() {
	case_dir=$(mktemp -d "$tmp/case.XXXXXX")
	printf '%s\n' TELEGRAM_BOT_TOKEN=123:abc TELEGRAM_CHAT_ID=-100 NODE_LABEL=host-a "$@" >"$case_dir/env"
	rm -f "$tmp/telegram-down" "$tmp/calls"
}

# newest HEIGHT MINUTE: the fake indexer's newest block is from that minute after 09:00 UTC.
newest() { echo "$1 $((t0 + $2 * 60))" >"$tmp/newest"; }

# at MINUTE [ARG...]: runs the script at that minute after 09:00 UTC.
at() {
	local minute=$1
	shift
	: >"$tmp/sent"
	: >"$tmp/journal"
	rm -f "$tmp/calls-sql"
	status=0
	PATH="$tmp/bin:$PATH" FAKE_DIR=$tmp TN_ALERT_ENV="$case_dir/env" TN_ALERT_STATE="$case_dir/state" \
		TN_ALERT_NOW=$((t0 + minute * 60)) TELEGRAM_API=http://127.0.0.1:$port \
		bash "$script" "$@" >"$tmp/out" 2>/dev/null || status=$?
}

same() { # same NAME GOT WANT
	if [ "$2" = "$3" ]; then
		echo "ok   $1"
	else
		fails=$((fails + 1))
		printf 'FAIL %s\n  want: %s\n  got:  %s\n' "$1" "$3" "$2"
	fi
}
lines() { [ $# -eq 0 ] || printf '%s\n' "$@"; }
sent() { same "$1" "$(cat "$tmp/sent")" "$(lines "${@:2}")"; }
out() { same "$1" "$(cat "$tmp/out")" "$(lines "${@:2}")"; }
exited() { same "$1" "$status" "$2"; }
height() { same "$1" "$(cut -d' ' -f1 "$case_dir/state/leader-state")" "$2"; }

ran="TN ALERT: a leader-only action ran for a wallet other than the leader."
refused="TN notice: leader-only actions keep being refused for a wallet other than the leader."
db=("INDEXER_DB='host=db.example dbname=indexer user=tn_alert'" INDEXER_DB_PASSWORD=pass-word)

echo "# the list of actions matches the migrations"
same "leader-only actions" "$(sed -n 's/^ACTIONS="\(.*\)"$/\1/p' "$script")" "$(
	find "$here/../../internal/migrations" -name '*.sql' -exec cat {} + | awk '
		/^CREATE (OR REPLACE )?ACTION/ { public = 0; name = $0; sub(/.*ACTION (IF NOT EXISTS )?/, "", name); sub(/[^a-z0-9_].*/, "", name) }
		/PUBLIC/ { public = 1 }
		public && /check_leader_authorization\(\)|@leader_sender = @signer/ { print name }' |
		sort -u | paste -sd' '
)"

echo "# settings and arguments"
new_case
rm -f "$tmp/psql-args"
at 0; sent "no INDEXER_DB: nothing"; exited "no INDEXER_DB exits 0" 0
same "no INDEXER_DB: no query, no state" "$(ls "$tmp/psql-args" "$case_dir/state" 2>/dev/null || true)" ""
at 0 --from 1 --to 2; exited "a range without INDEXER_DB exits 2" 2
at 0 --test; sent "--test" "host-a: test message from tn-leader-alert"
new_case "${db[@]}" LEADER_SENDERS=0xnothex
at 0; exited "LEADER_SENDERS that is not hex exits 2" 2
new_case "${db[@]}"
newest 100 0
for args in "--from 5" "--from 9 --to 5" "--from x --to 5" "--to 5 --from 1" "--tset"; do
	# shellcheck disable=SC2086
	at 0 $args; exited "$args exits 2" 2
done

echo "# new blocks"
new_case "${db[@]}"
newest 100 0
at 0; sent "first run: nothing"; height "first run starts at the newest block" 100
same "first run reads no transactions" "$(ls "$tmp/calls-sql" 2>/dev/null || true)" ""
same "the session is read-only" "$(grep -c default_transaction_read_only=on "$tmp/psql-options")" 1
same "no password on the command line" "$(grep -c pass-word "$tmp/psql-args")" 0
newest 130 5; : >"$tmp/calls"
at 5; sent "no calls: nothing"; exited "exits 0" 0; height "height moves" 130
newest 160 10; echo "0x11 ran auto_digest: 1 time(s), blocks 140 to 140" >"$tmp/calls"
at 10; sent "a call that ran" "$ran" "0x11 ran auto_digest: 1 time(s), blocks 140 to 140"
same "in the journal too" "$(cat "$tmp/journal")" "$(cat "$tmp/sent")"
newest 190 15; echo "0x11 was refused 3 time(s), blocks 170 to 180: auto_digest" >"$tmp/calls"
at 15; sent "refused calls: no sound" "[silent] $refused" "0x11 was refused 3 time(s), blocks 170 to 180: auto_digest"
at 16; sent "no new block: nothing"; exited "no new block exits 0" 0
newest 220 20; lines "0x11 ran auto_digest: 1 time(s), blocks 200 to 200" "0x22 was refused 3 time(s), blocks 200 to 210: auto_digest" >"$tmp/calls"
at 20; sent "both" "$ran" "0x11 ran auto_digest: 1 time(s), blocks 200 to 200" "0x22 was refused 3 time(s), blocks 200 to 210: auto_digest"

echo "# a failed send is retried from the same block"
touch "$tmp/telegram-down"
newest 250 25; echo "0x11 ran auto_digest: 1 time(s), blocks 240 to 240" >"$tmp/calls"
at 25; sent "send fails"; exited "exits 1" 1; height "height stays" 220
rm "$tmp/telegram-down"
newest 280 30
at 30; sent "retried" "$ran" "0x11 ran auto_digest: 1 time(s), blocks 240 to 240"; height "height moves" 280
same "reads from the block it kept" "$(grep -c 'block > 220 ' "$tmp/calls-sql")" 1
newest 310 35; for i in $(seq 100); do echo "0x$i ran auto_digest: 1 time(s), blocks 300 to 300"; done >"$tmp/calls"
at 35; exited "a long message is cut and sent" 0; same "it ends with ..." "$(tail -c 4 "$tmp/sent")" "..."

echo "# the database does not answer"
new_case "${db[@]}"
newest 100 0
at 0
rm "$tmp/newest"
at 5; sent "5 min: nothing"; exited "exits 1" 1
at 10; sent "10 min: one message" "TN: leader-only actions are not checked after 2026-01-05 09:00 UTC, the indexer's database does not answer."
at 15; sent "15 min: nothing"
at 90; sent "90 min: nothing"
newest 600 95; echo "0x11 ran auto_digest: 1 time(s), blocks 300 to 300" >"$tmp/calls"
at 95; sent "it answers: the blocks in between are read" "$ran" "0x11 ran auto_digest: 1 time(s), blocks 300 to 300" \
	"TN: leader-only actions are checked again, up to block 600."
same "from the last checked block" "$(grep -c 'block > 100 ' "$tmp/calls-sql")" 1
newest 630 100; : >"$tmp/calls"
at 100; sent "then nothing"
rm "$tmp/calls"
newest 660 105
at 105; exited "only the second query fails: exits 1" 1; height "and the height stays" 630
newest 720 115
at 115; sent "15 min later: one message" "TN: leader-only actions are not checked after 2026-01-05 10:40 UTC, the indexer's database does not answer."
new_case "${db[@]}"
rm "$tmp/newest"
at 0; sent "no answer on the first run: nothing"
touch "$tmp/telegram-down"
at 10; sent "send fails"
rm "$tmp/telegram-down"
at 15; sent "retried" "TN: leader-only actions are not checked after 2026-01-05 09:00 UTC, the indexer's database does not answer."
newest 100 20
at 20; sent "the first answer" "TN: leader-only actions are checked again, up to block 100."; height "starts at the newest block" 100

echo "# the indexer is behind"
new_case "${db[@]}"
newest 100 0; : >"$tmp/calls"
at 0
at 9; sent "9 min: nothing"
at 10; sent "10 min: one message" "TN: leader-only actions are not checked after 2026-01-05 09:00 UTC, the indexer has no newer block."
newest 110 5
at 30; sent "it catches up slowly: nothing"; height "the new blocks are read" 110
newest 140 31
at 31; sent "back on time" "TN: leader-only actions are checked again, up to block 140."
newest 50 40
at 40; sent "an indexer that starts over: nothing"; height "a lower block does not move the height back" 140
newest 60 41
at 41; sent "10 min later: one message" "TN: leader-only actions are not checked after 2026-01-05 09:31 UTC, the indexer has no newer block."
newest 150 45
at 45; sent "it passes the last checked block" "TN: leader-only actions are checked again, up to block 150."

echo "# a range by hand"
new_case "${db[@]}"
newest 100 0; echo "0x11 ran auto_digest: 1 time(s), blocks 40 to 40" >"$tmp/calls"
at 0 --from 10 --to 100; out "prints the calls" "0x11 ran auto_digest: 1 time(s), blocks 40 to 40"
sent "sends nothing"; exited "exits 0" 0
same "logs and saves nothing" "$(cat "$tmp/journal"; ls "$case_dir")" env
: >"$tmp/calls"
at 0 --from 10 --to 100; out "nothing found" "nothing to report in blocks 10 to 100"
at 0 --from 10 --to 101; out "a range above the newest block prints nothing"; exited "and exits 1" 1

if [ -z "${PG_TEST_CONTAINER:-}" ]; then
	echo "# PG_TEST_CONTAINER is not set: the SQL was not run"
else
	pg() { docker exec -i "$PG_TEST_CONTAINER" psql -X -q -At -v ON_ERROR_STOP=1 -h 127.0.0.1 -U postgres "$@"; }
	cat >"$tmp/bin/psql" <<EOF
#!/bin/sh
exec docker exec -i -e PGOPTIONS -e PGPASSWORD -e PGCONNECT_TIMEOUT "$PG_TEST_CONTAINER" psql "\$@"
EOF
	[ -n "$(pg -c "SELECT 1 FROM pg_database WHERE datname = 'leader_alert_test'")" ] || pg -c 'CREATE DATABASE leader_alert_test'
	# The two tables as the indexer defines them, and a role that may only read them.
	pg -d leader_alert_test <<'EOF'
SET client_min_messages = warning;
CREATE TABLE IF NOT EXISTS blocks (
	height INT8 PRIMARY KEY, hash BYTEA NOT NULL UNIQUE, proposer BYTEA NOT NULL, app_hash BYTEA NOT NULL,
	validator_set BYTEA[] NOT NULL, active_validators INT4[] NOT NULL, stamp_ms BIGINT);
CREATE TABLE IF NOT EXISTS transactions (
	block BIGINT NOT NULL REFERENCES blocks (height), index INT NOT NULL, hash BYTEA NOT NULL UNIQUE,
	sender BYTEA NOT NULL, result_code INT NOT NULL, log TEXT NOT NULL, gas_used BIGINT NOT NULL, action TEXT,
	dest_data_provider BYTEA, dest_stream_id TEXT, PRIMARY KEY (block, index));
TRUNCATE blocks, transactions;
DO $$ BEGIN CREATE ROLE tn_alert LOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END $$;
GRANT SELECT ON blocks, transactions TO tn_alert;
EOF
	leader=02$(printf 'aa%.0s' {1..32}) next_leader=03$(printf 'bb%.0s' {1..32}) leader_address=$(printf 'cc%.0s' {1..20})
	w1=$(printf '11%.0s' {1..20}) w2=$(printf '22%.0s' {1..20}) w3=$(printf '33%.0s' {1..20})

	# blocks FROM TO MINUTE PROPOSER: these blocks, one second apart from that minute on.
	blocks() {
		pg -d leader_alert_test -c "INSERT INTO blocks SELECT h, sha256(h::text::bytea), '\\x$4', '\\x00', '{}', '{}',
			($t0 + $3 * 60 + h - $1) * 1000::bigint FROM generate_series($1, $2) h"
	}
	# tx BLOCK SENDER CODE ACTION...: one transaction for each action.
	tx() {
		local block=$1 sender=$2 code=$3 action
		shift 3
		for action; do
			echo "INSERT INTO transactions SELECT $block, count(*), sha256(('$block-' || count(*))::bytea), '\\x$sender', $code, '', 0,
				nullif('$action', '') FROM transactions WHERE block = $block;"
		done | pg -d leader_alert_test
	}
	db=("INDEXER_DB='host=127.0.0.1 dbname=leader_alert_test user=tn_alert'")
	read -r -a actions <<<"$(sed -n 's/^ACTIONS="\(.*\)"$/\1/p' "$script")"

	echo "# SQL: which calls count"
	blocks 1 100 0 "$leader"
	tx 10 "$leader" 0 "${actions[@]}"
	tx 11 "$leader" 1 "${actions[@]}"
	tx 12 "$w1" 0 insert_records transfer maa_exec:insert_records auto_digest_v2 ""
	tx 13 "$w1" 1 insert_records insert_records insert_records
	new_case "${db[@]}"
	at 5 --from 1 --to 100; out "the leader, other actions and rows without an action are quiet" "nothing to report in blocks 1 to 100"
	tx 20 "$w1" 0 "${actions[@]}"
	want=("${actions[@]/#/0x$w1 ran }")
	at 5 --from 1 --to 100; out "every leader-only action is reported" "${want[@]/%/: 1 time(s), blocks 20 to 20}"
	tx 30 "$w2" 0 AUTO_DIGEST maa_exec:auto_digest
	tx 32 "$w2" 0 Auto_Digest
	at 5 --from 30 --to 32; out "any case, and calls of an agent wallet" "0x$w2 ran auto_digest: 2 time(s), blocks 30 to 32" \
		"0x$w2 ran maa_exec:auto_digest: 1 time(s), blocks 30 to 30"
	at 5 --from 31 --to 31; out "only the blocks of the range" "nothing to report in blocks 31 to 31"
	at 5 --from 32 --to 32; out "with its first and last block" "0x$w2 ran auto_digest: 1 time(s), blocks 32 to 32"
	at 5 --from 1 --to 101; exited "a range the indexer has not reached exits 1" 1

	echo "# SQL: who is the leader"
	tx 40 "$leader_address" 0 auto_digest
	at 5 --from 40 --to 40; out "the leader's address without LEADER_SENDERS" "0x$leader_address ran auto_digest: 1 time(s), blocks 40 to 40"
	new_case "${db[@]}" "LEADER_SENDERS='0x${w3^^} 0x${leader_address^^}'"
	at 5 --from 40 --to 40; out "the leader's address in LEADER_SENDERS" "nothing to report in blocks 40 to 40"
	blocks 101 200 2 "$next_leader"
	tx 101 "$next_leader" 0 auto_digest
	tx 101 "$leader" 0 auto_digest
	at 5 --from 1 --to 200; same "the leader of each block counts" "$(grep -c "0x$leader ran auto_digest: 1 time(s), blocks 101 to 101" "$tmp/out"; grep -c "$next_leader" "$tmp/out")" $'1\n0'

	echo "# SQL: refused calls"
	new_case "${db[@]}"
	tx 50 "$w3" 1 auto_digest
	tx 51 "$w3" 5 sign_attestation
	at 5 --from 50 --to 60; out "two: nothing" "nothing to report in blocks 50 to 60"
	tx 52 "$w3" 1 auto_digest
	at 5 --from 50 --to 60; out "three" "0x$w3 was refused 3 time(s), blocks 50 to 52: auto_digest, sign_attestation"
	tx 53 "$w2" 0 auto_digest
	at 5 --from 50 --to 60; out "calls that ran come first" "0x$w2 ran auto_digest: 1 time(s), blocks 53 to 53" \
		"0x$w3 was refused 3 time(s), blocks 50 to 52: auto_digest, sign_attestation"

	echo "# SQL: run by run"
	new_case "${db[@]}"
	at 5; sent "first run: nothing about the blocks before it"; height "starts at the newest block" 200
	blocks 201 220 10 "$next_leader"
	tx 201 "$w1" 0 trim_order_events
	tx 220 "$w1" 1 trim_order_events
	at 10; sent "a call that ran" "$ran" "0x$w1 ran trim_order_events: 1 time(s), blocks 201 to 201"
	at 11; sent "only once"
	blocks 221 230 600 "$next_leader"
	tx 230 "$w1" 1 trim_order_events
	at 600; sent "second refused call: nothing"
	blocks 231 240 1200 "$next_leader"
	tx 235 "$w1" 1 batch_digest
	tx 235 "$w2" 1 batch_digest batch_digest
	at 1200; sent "third within 24 hours" "[silent] $refused" "0x$w1 was refused 3 time(s), blocks 220 to 235: batch_digest, trim_order_events"
	blocks 241 250 1210 "$next_leader"
	tx 241 "$w1" 1 batch_digest batch_digest batch_digest
	at 1210; sent "more of them: nothing"
	blocks 251 260 2690 "$next_leader"
	at 2690
	blocks 261 270 2695 "$next_leader"
	tx 261 "$w2" 1 batch_digest
	at 2695; sent "a third one more than 24 hours later: nothing"

	echo "# SQL: refused calls before the first run"
	new_case "${db[@]}"
	blocks 271 280 2700 "$next_leader"
	tx 271 "$w3" 1 auto_digest auto_digest auto_digest
	at 2700; sent "first run: nothing"
	blocks 281 290 2705 "$next_leader"
	tx 281 "$w3" 1 auto_digest auto_digest
	at 2705; sent "two after it: nothing"
	blocks 291 300 2710 "$next_leader"
	tx 291 "$w3" 1 auto_digest
	at 2710; sent "three after it" "[silent] $refused" "0x$w3 was refused 3 time(s), blocks 281 to 291: auto_digest"
fi

[ "$fails" -eq 0 ] && echo "all passed" || echo "$fails failed"
[ "$fails" -eq 0 ]
