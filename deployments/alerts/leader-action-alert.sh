#!/usr/bin/env bash
# Tells operators when a wallet other than the block leader runs an action that
# only the leader may run, such as auto_digest. Each run reads the transactions
# that the network's indexer stored since the last run, from the indexer's
# PostgreSQL database, and sends a message when for such a wallet
# - a leader-only action succeeded, or
# - three or more calls were refused within 24 hours (sent without a sound).
# After a gap, the calls of the whole gap and of the 24 hours before it count together.
# One message says when no new block could be checked for STALL_MINUTES, and one
# says when blocks are checked again.
# The script does nothing until INDEXER_DB is set.
#
# Settings come from /etc/tn-alert/telegram.env (see README.md):
#   TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID  where the message goes
#   TELEGRAM_TOPIC_ID                     topic (thread) in a forum chat, optional
#   INDEXER_DB                            the indexer's database, as a psql connection string
#   INDEXER_DB_PASSWORD                   its password, kept out of the command line
#   LEADER_SENDERS                        more sender ids of the leader, optional
#   NODE_LABEL                            host name in the test message, default the hostname
#   NETWORK_LABEL                         network name in the message, default TN
#   STALL_MINUTES                         default 10
# Without a token and a chat id, every message goes to the system journal only.
#
# Usage: tn-leader-alert                  check the blocks stored since the last run
#        tn-leader-alert --from N --to M  print what blocks N to M hold, send and save nothing
#        tn-leader-alert --test           send a test message
set -euo pipefail

# Every public action in internal/migrations that refuses all senders but the
# leader. leader-action-alert.test.sh compares this list with the migrations.
ACTIONS="auto_digest auto_prune_duplicates batch_digest batch_prune_duplicates sign_attestation trim_order_events trim_transaction_events"

ENV_FILE=${TN_ALERT_ENV:-/etc/tn-alert/telegram.env}
STATE_DIR=${TN_ALERT_STATE:-/var/lib/tn-alert}
if [ -r "$ENV_FILE" ]; then
	# shellcheck disable=SC1090
	. "$ENV_FILE"
fi
INDEXER_DB=${INDEXER_DB:-}
NODE_LABEL=${NODE_LABEL:-$(hostname)}
NETWORK_LABEL=${NETWORK_LABEL:-TN}
STALL_MINUTES=${STALL_MINUTES:-10}
# For tests: another Telegram server, and a fixed time (TN_ALERT_NOW, Unix seconds).
TELEGRAM_API=${TELEGRAM_API:-https://api.telegram.org}
leaders=${LEADER_SENDERS:-}
leaders=${leaders,,}
leaders=${leaders//0x/}
if ! [[ $leaders =~ ^[0-9a-f\ ]*$ ]]; then
	echo "tn-leader-alert: LEADER_SENDERS must be hex ids split by spaces" >&2
	exit 2
fi

# send TEXT [silent]: silent makes the message arrive without a sound.
send() {
	local text=$1 code extra=() logged=0
	# Telegram refuses a message above 4096 characters.
	[ "${#text}" -le 4000 ] || text="${text:0:4000}..."
	logger -t tn-leader-alert -- "$text" || logged=1
	if [ -z "${TELEGRAM_BOT_TOKEN:-}" ] || [ -z "${TELEGRAM_CHAT_ID:-}" ]; then
		echo "tn-leader-alert: no Telegram token or chat id set, wrote the alert to the journal only" >&2
		return "$logged"
	fi
	if [ -n "${TELEGRAM_TOPIC_ID:-}" ]; then
		extra+=(--data-urlencode "message_thread_id=${TELEGRAM_TOPIC_ID}")
	fi
	if [ "${2:-}" = silent ]; then
		extra+=(--data-urlencode "disable_notification=true")
	fi
	# The URL holds the token, so it goes through stdin, not the command line.
	code=$(printf 'url = "%s/bot%s/sendMessage"\n' "$TELEGRAM_API" "$TELEGRAM_BOT_TOKEN" |
		curl -sS -m 20 -o /dev/null -w '%{http_code}' -K - \
			--data-urlencode "chat_id=${TELEGRAM_CHAT_ID}" ${extra[@]+"${extra[@]}"} \
			--data-urlencode "text=${text}") || code=000
	if [ "$code" != 200 ]; then
		echo "tn-leader-alert: Telegram answered HTTP $code" >&2
		return 1
	fi
}

# Runs the SQL on stdin in a session that can only read.
query() {
	PGPASSWORD=${INDEXER_DB_PASSWORD:-} PGCONNECT_TIMEOUT=10 \
		PGOPTIONS='-c default_transaction_read_only=on -c statement_timeout=60s' \
		psql -X -w -q -At -v ON_ERROR_STOP=1 -d "$INDEXER_DB"
}

# Prints the height and the time (Unix seconds) of the indexer's newest block.
newest_block() {
	query <<<"SELECT height || ' ' || stamp_ms / 1000 FROM blocks ORDER BY height DESC LIMIT 1;" |
		grep -E '^[0-9]+ [0-9]+$'
}

# calls AFTER TO [HOURS START]: one line per wallet and action that ran in the
# blocks above AFTER up to TO, then one line per wallet whose refused calls
# reached three there, counting those in the HOURS before AFTER too, but only
# above block START. A wallet that was at three already is left out.
#
# The leader's node signs with its node key, so the sender of its jobs is the
# public key that the indexer stores as the block's proposer. The engine
# ignores the case of an action name, so this does too.
calls() {
	query <<EOSQL
WITH calls AS (
	SELECT t.block, t.result_code = 0 AS ran, '0x' || encode(t.sender, 'hex') AS wallet,
		lower(t.action) AS action
	FROM transactions t
	JOIN blocks b ON b.height = t.block
	WHERE t.block <= $2
		AND t.block > greatest(${4:-0}, least($1, (
			SELECT height - 1 FROM blocks
			WHERE stamp_ms > (SELECT stamp_ms FROM blocks WHERE height = $1) - ${3:-0} * 3600000
			ORDER BY stamp_ms LIMIT 1)))
		AND lower(t.action) = ANY (string_to_array('$ACTIONS maa_exec:${ACTIONS// / maa_exec:}', ' '))
		AND t.sender <> b.proposer
		AND encode(t.sender, 'hex') <> ALL (string_to_array('$leaders', ' '))
)
SELECT line FROM (
	SELECT 1 AS part, count(*) AS n, format('%s ran %s: %s time(s), blocks %s to %s',
		wallet, action, count(*), min(block), max(block)) AS line
	FROM calls WHERE ran AND block > $1 GROUP BY wallet, action
	UNION ALL
	SELECT 2, count(*), format('%s was refused %s time(s), blocks %s to %s: %s',
		wallet, count(*), min(block), max(block), string_agg(DISTINCT action, ', '))
	FROM calls WHERE NOT ran GROUP BY wallet
	HAVING count(*) >= 3 AND count(*) FILTER (WHERE block <= $1) < 3
) found ORDER BY part, n DESC, line;
EOSQL
}

usage() {
	echo "usage: tn-leader-alert [--test | --from HEIGHT --to HEIGHT]" >&2
	exit 2
}

utc() { date -u -d "@$1" +'%F %H:%M UTC'; }

from="" to=""
case "$#:${1:-}:${3:-}" in
0::) ;;
1:--test:)
	send "${NODE_LABEL}: test message from tn-leader-alert"
	exit
	;;
4:--from:--to)
	from=$2 to=$4
	[[ "$from $to" =~ ^[1-9][0-9]*\ [1-9][0-9]*$ ]] || usage
	[ "$from" -le "$to" ] || usage
	;;
*) usage ;;
esac

if [ -n "$from" ]; then
	if [ -z "$INDEXER_DB" ]; then
		echo "tn-leader-alert: INDEXER_DB is not set" >&2
		exit 2
	fi
	newest=$(newest_block)
	if [ "$to" -gt "${newest% *}" ]; then
		echo "tn-leader-alert: the indexer's newest block is ${newest% *}" >&2
		exit 1
	fi
	lines=$(calls "$((from - 1))" "$to")
	echo "${lines:-nothing to report in blocks ${from} to ${to}}"
	exit
fi
[ -n "$INDEXER_DB" ] || exit 0

mkdir -p "$STATE_DIR"
now=${TN_ALERT_NOW:-$(date -u +%s)}
state="$STATE_DIR/leader-state"
failed=0

# Saved state: the last checked block (0 before the first one), the time up to
# which blocks were checked, whether the message about unchecked blocks is out
# (1) or not (0), and the block of the first run.
height=0 checked=$now blind=0 start=0
if [ -r "$state" ]; then
	read -r height checked blind start <"$state" || true
fi
if ! [[ "$height $checked $blind $start" =~ ^[0-9]+\ [0-9]+\ [01]\ [0-9]+$ ]]; then
	height=0 checked=$now blind=0 start=0
fi

lines="" why="the indexer's database does not answer"
if newest=$(newest_block) &&
	{ [ "$height" -eq 0 ] || [ "${newest% *}" -le "$height" ] || lines=$(calls "$height" "${newest% *}" 24 "$start"); }; then
	why="the indexer has no newer block"
	[ "${newest% *}" -lt "$height" ] || checked=${newest#* }
	case $lines in
	"") ;;
	*" ran "*)
		send "${NETWORK_LABEL} ALERT: a leader-only action ran for a wallet other than the leader."$'\n'"$lines" || failed=1
		;;
	*)
		send "${NETWORK_LABEL} notice: leader-only actions keep being refused for a wallet other than the leader."$'\n'"$lines" silent || failed=1
		;;
	esac
	# The height only moves once the message is out, so a failed send is
	# retried on the next run.
	if [ "$failed" -eq 0 ] && [ "${newest% *}" -gt "$height" ]; then
		[ "$height" -gt 0 ] || start=${newest% *}
		height=${newest% *}
	fi
else
	failed=1
fi

if [ $(((now - checked) / 60)) -ge "$STALL_MINUTES" ]; then
	if [ "$blind" -eq 0 ]; then
		if send "${NETWORK_LABEL}: leader-only actions are not checked after $(utc "$checked"), ${why}."; then
			blind=1
		else
			failed=1
		fi
	fi
elif [ "$blind" -eq 1 ]; then
	if send "${NETWORK_LABEL}: leader-only actions are checked again, up to block ${height}."; then
		blind=0
	else
		failed=1
	fi
fi

printf '%s %s %s %s\n' "$height" "$checked" "$blind" "$start" >"$state.tmp"
sync "$state.tmp" 2>/dev/null || true
mv -f "$state.tmp" "$state"
exit "$failed"
