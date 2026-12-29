#!/usr/bin/env bash
# Tests url-alert.sh against a local fake: one HTTP server answers /<target>
# with the status in $tmp/status/<target> (no file: it closes the connection
# without an answer) and records each Telegram sendMessage text. logger is a
# fake too. Needs bash, python3 and curl.
#
# Usage: ./url-alert.test.sh
set -euo pipefail

script=$(cd "$(dirname "$0")" && pwd)/url-alert.sh
tmp=$(mktemp -d)
trap 'kill "$server" 2>/dev/null || true; rm -rf "$tmp"' EXIT
mkdir -p "$tmp/bin" "$tmp/status"

exec 3< <(exec python3 -I - "$tmp" <<'EOF'
import http.server, os, sys, urllib.parse
d = sys.argv[1]
class Fake(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass
    def reply(self, code):
        self.send_response(code)
        self.send_header('content-length', '0')
        self.end_headers()
    def do_GET(self):
        try:
            with open(os.path.join(d, 'status', urllib.parse.urlsplit(self.path).path.strip('/'))) as f:
                self.reply(int(f.read()))
        except (OSError, ValueError):
            self.close_connection = True
    def do_POST(self):
        body = self.rfile.read(int(self.headers.get('content-length', 0))).decode()
        if os.path.exists(os.path.join(d, 'telegram-down')):
            return self.reply(502)
        form = urllib.parse.parse_qs(body)
        with open(os.path.join(d, 'sent'), 'a') as f:
            f.write(form['text'][0] + '\n')
        with open(os.path.join(d, 'where'), 'w') as f:
            f.write(form['chat_id'][0] + ' ' + form.get('message_thread_id', ['-'])[0] + '\n')
        self.reply(200)
server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Fake)
print(server.server_address[1], flush=True)
server.serve_forever()
EOF
)
server=$!
read -r port <&3
web=http://127.0.0.1:$port

cat >"$tmp/bin/logger" <<'EOF'
#!/bin/sh
# logger appends the message, its last argument, to $FAKE_DIR/journal.
for a; do :; done
printf '%s\n' "$a" >>"$FAKE_DIR/journal"
EOF
chmod +x "$tmp/bin/logger"

t0=$(date -u -d '2026-12-27 09:00' +%s)
fails=0 status=0 case_dir="" run_args=()

# new_case SETTING...: a fresh state directory and settings file, all addresses silent.
new_case() {
	case_dir=$(mktemp -d "$tmp/case.XXXXXX")
	printf '%s\n' TELEGRAM_BOT_TOKEN=123:abc TELEGRAM_CHAT_ID=-100 "$@" >"$case_dir/env"
	rm -f "$tmp/status/"* "$tmp/telegram-down"
}

# at MINUTE [TARGET=STATUS|TARGET=-]...: sets what each address answers (- for
# no answer), then runs the script at that minute after 09:00 UTC.
at() {
	local minute=$1 kv
	shift
	for kv; do
		if [ "${kv#*=}" = - ]; then
			rm -f "$tmp/status/${kv%%=*}"
		else
			echo "${kv#*=}" >"$tmp/status/${kv%%=*}"
		fi
	done
	: >"$tmp/sent"
	: >"$tmp/journal"
	status=0
	PATH="$tmp/bin:$PATH" FAKE_DIR=$tmp TN_ALERT_ENV="$case_dir/env" TN_ALERT_STATE="$case_dir/state" \
		TN_ALERT_NOW=$((t0 + minute * 60)) TELEGRAM_API=$web \
		bash "$script" ${run_args[@]+"${run_args[@]}"} >/dev/null 2>&1 || status=$?
}

check() { # check NAME FILE [LINE...]: FILE holds exactly these lines
	local name=$1 file=$2 want=""
	shift 2
	[ $# -eq 0 ] || want=$(printf '%s\n' "$@")
	if [ "$(cat "$file")" = "$want" ]; then
		echo "ok   $name"
	else
		fails=$((fails + 1))
		printf 'FAIL %s\n  want: %s\n  got:  %s\n' "$name" "$want" "$(cat "$file")"
	fi
}
sent() { check "$1" "$tmp/sent" "${@:2}"; }
journal() { check "$1" "$tmp/journal" "${@:2}"; }
exited() { # exited NAME STATUS: the run exited with this status
	if [ "$status" = "$2" ]; then
		echo "ok   $1"
	else
		fails=$((fails + 1))
		echo "FAIL $1: exit status $status, want $2"
	fi
}

echo "# one address goes down and comes back, the other stays up"
new_case TELEGRAM_TOPIC_ID=42 "WATCH_URLS='v0=$web/v0?limit=1 v1:401=$web/v1'"
at 0 v0=200 v1=401; sent "both answer"; exited "both answer, exit 0" 0
at 2 v0=503; sent "first failure"
at 4; sent "second failure"
at 6; sent "third failure" "v0 DOWN: 3 checks in a row failed since 09:02 UTC. It answers HTTP 503 instead of 200."
check "chat and topic" "$tmp/where" "-100 42"
journal "third failure, journal" "v0 DOWN: 3 checks in a row failed since 09:02 UTC. It answers HTTP 503 instead of 200."
at 64; sent "no repeat before 60 min"
at 66 v0=-; sent "repeat" "v0 DOWN: 5 checks in a row failed since 09:02 UTC. It does not answer."
at 68 v0=200; sent "it answers again" "v0 OK: it answers again, after 66 min."
at 70; sent "only one OK message"

echo "# short failures"
new_case "WATCH_URLS='v0=$web/v0'"
at 0 v0=503; at 2; at 4 v0=200; sent "two failures, then an answer"
at 6 v0=503; at 8; sent "the count starts again"
at 10; sent "three in a row" "v0 DOWN: 3 checks in a row failed since 09:06 UTC. It answers HTTP 503 instead of 200."

echo "# an address that should answer 401"
new_case "WATCH_URLS='v1:401=$web/v1'" WATCH_FAILS=1
at 0 v1=401; sent "401 is the good answer"
at 2 v1=200; sent "200 is not" "v1 DOWN: 1 checks in a row failed since 09:02 UTC. It answers HTTP 200 instead of 401."

echo "# Telegram is down too"
new_case "WATCH_URLS='v0=$web/v0'"
at 0; at 2; touch "$tmp/telegram-down"
at 4; sent "the message fails"; exited "failed send exits 1" 1
rm "$tmp/telegram-down"
at 6; sent "sent on the next run" "v0 DOWN: 4 checks in a row failed since 09:00 UTC. It does not answer."
touch "$tmp/telegram-down"
at 8 v0=200; exited "failed OK exits 1" 1
rm "$tmp/telegram-down"
at 10; sent "OK sent on the next run" "v0 OK: it answers again, after 8 min."
at 12 v0=503; at 14; at 16; sent "down again" "v0 DOWN: 3 checks in a row failed since 09:12 UTC. It answers HTTP 503 instead of 200."
touch "$tmp/telegram-down"
at 18 v0=200; exited "this OK fails too" 1
rm "$tmp/telegram-down"
at 20 v0=503; sent "no OK while it is down"
at 22; at 24; sent "only the new outage" "v0 DOWN: 3 checks in a row failed since 09:20 UTC. It answers HTTP 503 instead of 200."

echo "# one address twice, with different answers"
new_case "WATCH_URLS='v1:401=$web/v1 test=$web/v1'"
at 0 v1=401; at 2; at 4; sent "only the wrong one is down" "test DOWN: 3 checks in a row failed since 09:00 UTC. It answers HTTP 401 instead of 200."
at 6; sent "no false OK"

echo "# the list is emptied and filled again"
new_case "WATCH_URLS='v0=$web/v0'"
at 0; at 2; at 4; sent "down" "v0 DOWN: 3 checks in a row failed since 09:00 UTC. It does not answer."
echo "WATCH_URLS=" >>"$case_dir/env"
at 6; exited "empty list, exit 0" 0
echo "WATCH_URLS='v0=$web/v0'" >>"$case_dir/env"
at 8; at 10; sent "the count starts again"
at 12; sent "down is reported again" "v0 DOWN: 3 checks in a row failed since 09:08 UTC. It does not answer."

echo "# settings"
new_case
at 0; sent "no addresses"; exited "no addresses, exit 0" 0
new_case "WATCH_URLS='$web/v0'"
at 0; exited "an address without a label exits 2" 2
new_case TELEGRAM_BOT_TOKEN= "WATCH_URLS='v0=$web/v0'" WATCH_FAILS=1
at 0; sent "no token"; journal "no token: journal only" "v0 DOWN: 1 checks in a row failed since 09:00 UTC. It does not answer."
new_case
run_args=(--test)
at 0; sent "test message" "test message from tn-url-alert on $(hostname)"
run_args=()

[ "$fails" -eq 0 ] && echo "all passed" || echo "$fails failed"
[ "$fails" -eq 0 ]
