#!/usr/bin/env bash
# Watches web addresses from another host and sends a Telegram message when one
# stops answering.
#
# Each run calls every address in WATCH_URLS once. When WATCH_FAILS runs in a
# row failed for an address, a message goes out. It repeats every
# REPEAT_MINUTES while the address keeps failing, and one message says when it
# answers again. Run it on a host other than the one it watches, or it stops
# together with it.
#
# Settings come from /etc/tn-alert/telegram.env, shared with tn-node-alert:
#   TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID  where the message goes
#   TELEGRAM_TOPIC_ID                     topic (thread) in a forum chat, optional
#   WATCH_URLS                            addresses to watch, label=url pairs split by spaces.
#                                         An address must answer 200. For another
#                                         answer write label:status=url. An
#                                         answer with "stale":true has failed.
#                                         With label@address=url that server is
#                                         asked, whatever the name in the url leads
#                                         to. It must answer within 5 seconds, not 20,
#                                         and its certificate must last 10 days
#   WATCH_FAILS                           failed runs in a row before a message, default 3
#   REPEAT_MINUTES                        default 60
# Without a token and a chat id, every message goes to the system journal only.
#
# Usage: tn-url-alert          check the addresses
#        tn-url-alert --test   send a test message
set -euo pipefail

ENV_FILE=${TN_ALERT_ENV:-/etc/tn-alert/telegram.env}
STATE_DIR=${TN_ALERT_STATE:-/var/lib/tn-alert}
if [ -r "$ENV_FILE" ]; then
	# shellcheck disable=SC1090
	. "$ENV_FILE"
fi
WATCH_URLS=${WATCH_URLS:-}
WATCH_FAILS=${WATCH_FAILS:-3}
REPEAT_MINUTES=${REPEAT_MINUTES:-60}
# For tests: another Telegram server, and a fixed time (TN_ALERT_NOW, Unix seconds).
TELEGRAM_API=${TELEGRAM_API:-https://api.telegram.org}

send() {
	local text=$1 code topic=() logged=0
	logger -t tn-url-alert -- "$text" || logged=1
	if [ -z "${TELEGRAM_BOT_TOKEN:-}" ] || [ -z "${TELEGRAM_CHAT_ID:-}" ]; then
		echo "tn-url-alert: no Telegram token or chat id set, wrote the alert to the journal only" >&2
		return "$logged"
	fi
	if [ -n "${TELEGRAM_TOPIC_ID:-}" ]; then
		topic=(--data-urlencode "message_thread_id=${TELEGRAM_TOPIC_ID}")
	fi
	# The URL holds the token, so it goes through stdin, not the command line.
	code=$(printf 'url = "%s/bot%s/sendMessage"\n' "$TELEGRAM_API" "$TELEGRAM_BOT_TOKEN" |
		curl -sS -m 20 -o /dev/null -w '%{http_code}' -K - \
			--data-urlencode "chat_id=${TELEGRAM_CHAT_ID}" ${topic[@]+"${topic[@]}"} \
			--data-urlencode "text=${text}") || code=000
	if [ "$code" != 200 ]; then
		echo "tn-url-alert: Telegram answered HTTP $code" >&2
		return 1
	fi
}

hhmm() { date -u -d "@$1" +%H:%M; }

if [ "${1:-}" = "--test" ]; then
	send "test message from tn-url-alert on $(hostname)"
	exit
fi

read -r -d '' -a specs <<<"$WATCH_URLS" || true
if [ "${#specs[@]}" -eq 0 ]; then
	rm -f "$STATE_DIR/url-state" # an address that comes back later starts fresh
	exit 0
fi
for spec in "${specs[@]}"; do
	if ! [[ $spec =~ ^[A-Za-z0-9_.-]+(:[0-9]{3})?(@[0-9.]+)?=https?:// ]]; then
		echo "tn-url-alert: WATCH_URLS needs label=url, label:status=url or label@address=url, not ${spec}" >&2
		exit 2
	fi
done

mkdir -p "$STATE_DIR"
state=$STATE_DIR/url-state
now=${TN_ALERT_NOW:-$(date -u +%s)}
failed=0

# Saved state, one line per entry: the entry, failed runs in a row, when the
# first of them ran, when the last message about it went out (0 when none is
# open), and the minutes of an outage whose recovery message has not gone out
# yet (0 when none).
declare -A saved=()
if [ -r "$state" ]; then
	while read -r spec rest; do
		[[ $rest =~ ^[0-9]+\ [0-9]+\ [0-9]+\ [0-9]+$ ]] || continue
		saved[$spec]=$rest
	done <"$state"
fi

: >"$state.tmp"
for spec in "${specs[@]}"; do
	label=${spec%%=*} url=${spec#*=} want=200 limit=20 address="" server=()
	if [[ $label == *@* ]]; then
		address=${label##*@} label=${label%@*} limit=5
		server=(--connect-to "::${address}:")
	fi
	if [[ $label == *:* ]]; then
		want=${label##*:} label=${label%%:*}
	fi
	read -r fails since alerted_at recovery <<<"${saved[$spec]:-0 0 0 0}"

	got=$(curl -s -m "$limit" ${server[@]+"${server[@]}"} -w '\n%{http_code}' "$url") || got=000
	[[ $got == *'"stale":true'* ]] && got=old || got=${got##*$'\n'}
	# A renewal that keeps failing shows here before the certificate ends.
	if [ "$got" = "$want" ] && [ -n "$address" ] && [[ $url == https://* ]]; then
		host=${url#https://} host=${host%%/*}
		[[ $host == *:* ]] || host+=:443
		if ! cert=$(timeout 20 openssl s_client -connect "$address:${host##*:}" -servername "${host%:*}" 2>/dev/null </dev/null |
			openssl x509 2>/dev/null); then
			got=nocert
		elif ! openssl x509 -noout -checkend 864000 <<<"$cert" >/dev/null 2>&1; then
			got=cert
		fi
	fi
	if [ "$got" = "$want" ]; then
		if [ "$alerted_at" -gt 0 ]; then
			recovery=$(((now - since) / 60))
			[ "$recovery" -gt 0 ] || recovery=1
		fi
		fails=0 since=0 alerted_at=0
	else
		[ "$fails" -gt 0 ] || since=$now
		fails=$((fails + 1))
		if [ "$fails" -ge "$WATCH_FAILS" ] &&
			{ [ "$alerted_at" -eq 0 ] || [ $(((now - alerted_at) / 60)) -ge "$REPEAT_MINUTES" ]; }; then
			why="It answers HTTP ${got} instead of ${want}."
			case $got in
			000) why="It does not answer." ;;
			old) why="It answers with old data." ;;
			cert) why="Its certificate ends within 10 days." ;;
			nocert) why="Its certificate can't be read." ;;
			esac
			if send "${label} DOWN: ${fails} checks in a row failed since $(hhmm "$since") UTC. ${why}"; then
				alerted_at=$now recovery=0
			else
				failed=1
			fi
		fi
	fi

	# A recovery message that fails is kept and sent again on the next run.
	if [ "$recovery" -gt 0 ] && [ "$fails" -eq 0 ]; then
		if send "${label} OK: it answers again, after ${recovery} min."; then
			recovery=0
		else
			failed=1
		fi
	fi
	printf '%s %s %s %s %s\n' "$spec" "$fails" "$since" "$alerted_at" "$recovery" >>"$state.tmp"
done
sync "$state.tmp" 2>/dev/null || true
mv -f "$state.tmp" "$state"
exit "$failed"
