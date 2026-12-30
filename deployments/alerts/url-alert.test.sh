#!/usr/bin/env bash
# Tests url-alert.sh against a local fake: one HTTP server answers /<target>
# with the status in $tmp/status/<target>, and the text after it if there is one
# (no file: it closes the connection without an answer), and records each
# Telegram sendMessage text. The same server answers HTTPS on two more ports,
# with a certificate for api.test that lasts 30 days and one that lasts 5. logger
# is a fake too, and openssl can be made to fail. Needs bash, python3, curl and openssl.
#
# Usage: ./url-alert.test.sh
set -euo pipefail

script=$(cd "$(dirname "$0")" && pwd)/url-alert.sh
tmp=$(mktemp -d)
trap 'kill "$server" 2>/dev/null || true; rm -rf "$tmp"' EXIT
mkdir -p "$tmp/bin" "$tmp/status"
for days in 30 5; do
	openssl req -x509 -newkey rsa:2048 -nodes -days "$days" -subj /CN=api.test -addext subjectAltName=DNS:api.test \
		-keyout "$tmp/$days.key" -out "$tmp/$days.crt" 2>/dev/null
done
cat "$tmp/30.crt" "$tmp/5.crt" >"$tmp/ca.crt"

exec 3< <(exec python3 -I - "$tmp" <<'EOF'
import http.server, os, ssl, sys, threading, time, urllib.parse
d = sys.argv[1]
class Fake(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass
    def reply(self, code, body=''):
        self.send_response(int(code))
        self.send_header('content-length', str(len(body)))
        self.end_headers()
        self.wfile.write(body.encode())
    def do_GET(self):
        if self.path == '/slow':
            time.sleep(6)
        try:
            with open(os.path.join(d, 'status', urllib.parse.urlsplit(self.path).path.strip('/'))) as f:
                self.reply(*f.read().strip().split(' ', 1))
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
servers = [http.server.ThreadingHTTPServer(('127.0.0.1', 0), Fake) for _ in range(3)]
for server, days in zip(servers[1:], ('30', '5')):
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(os.path.join(d, days + '.crt'), os.path.join(d, days + '.key'))
    server.socket = context.wrap_socket(server.socket, server_side=True)
    threading.Thread(target=server.serve_forever, daemon=True).start()
print(*(server.server_address[1] for server in servers), flush=True)
servers[0].serve_forever()
EOF
)
server=$!
read -r port tls30 tls5 <&3
web=http://127.0.0.1:$port

cat >"$tmp/bin/logger" <<'EOF'
#!/bin/sh
# logger appends the message, its last argument, to $FAKE_DIR/journal.
for a; do :; done
printf '%s\n' "$a" >>"$FAKE_DIR/journal"
EOF
cat >"$tmp/bin/openssl" <<EOF
#!/bin/sh
# openssl is the real one, but it cannot connect while $tmp/no-tls exists.
[ "\$1" = s_client ] && [ -e "$tmp/no-tls" ] && exit 1
exec "$(command -v openssl)" "\$@"
EOF
chmod +x "$tmp/bin/logger" "$tmp/bin/openssl"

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
		TN_ALERT_NOW=$((t0 + minute * 60)) TELEGRAM_API=$web CURL_CA_BUNDLE=$tmp/ca.crt \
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

echo "# old data"
new_case "WATCH_URLS='v0=$web/v0'" WATCH_FAILS=1
at 0 v0='200 {"stale":false}'; sent "fresh data"
at 2 v0='200 {"stale":true}'; sent "old data" "v0 DOWN: 1 checks in a row failed since 09:02 UTC. It answers with old data."

echo "# one server asked by its address, whatever the name leads to"
new_case "WATCH_URLS='v1:401@127.0.0.1=https://api.test:$tls30/v1'" WATCH_FAILS=1
at 0 v1=401; sent "it answers for the name"
at 2 v1=-; sent "it does not" "v1 DOWN: 1 checks in a row failed since 09:02 UTC. It does not answer."
new_case "WATCH_URLS='v1:401@127.0.0.1=https://api.test:$tls5/v1'" WATCH_FAILS=1
at 0 v1=401; sent "a certificate for 5 more days" "v1 DOWN: 1 checks in a row failed since 09:00 UTC. Its certificate ends within 10 days."
new_case "WATCH_URLS='v1:401@127.0.0.1=https://api.test:$tls30/v1'" WATCH_FAILS=1
touch "$tmp/no-tls"
at 0 v1=401; sent "no connection for the certificate" "v1 DOWN: 1 checks in a row failed since 09:00 UTC. Its certificate can't be read."
rm "$tmp/no-tls"
new_case "WATCH_URLS='v1@127.0.0.1=https://other.test:$tls30/v1'" WATCH_FAILS=1
at 0 v1=200; sent "a certificate for another name" "v1 DOWN: 1 checks in a row failed since 09:00 UTC. It does not answer."

new_case "WATCH_URLS='name=$web/slow server@127.0.0.1=$web/slow'" WATCH_FAILS=1
at 0 slow=200; sent "6 seconds are too slow for one server" "server DOWN: 1 checks in a row failed since 09:00 UTC. It does not answer."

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
