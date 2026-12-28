#!/usr/bin/env bash
# Tests keep-default-route.sh on real routes, inside a container of the system
# the indexer server runs. Needs docker.
#
# Usage: ./keep-default-route.test.sh
set -euo pipefail
cd "$(dirname "$0")"

docker run --rm -i --cap-add NET_ADMIN -v "$PWD/keep-default-route.sh:/keep:ro" amazonlinux:2 bash -s <<'TEST'
set -euo pipefail
yum install -y -q iproute >/dev/null 2>&1
fail() { echo "FAIL: $1"; exit 1; }
export LEASES=/tmp/lease
router=$(ip -4 route show default | awk '{print $3}')
before=$(ip -4 route show)
printf 'lease {\n  option routers 192.0.2.1;\n}\nlease {\n  option routers %s;\n  option dhcp-lease-time 3600;\n}\n' "$router" >$LEASES

out=$(bash /keep 2>&1) || fail "it failed while the route was there: $out"
[ -z "$out" ] || fail "it spoke while the route was there: $out"
[ "$(ip -4 route show)" = "$before" ] || fail "it changed a healthy server"

ip -4 route del default
bash /keep | grep -q "is back, via $router" || fail "it did not say that the route is back"
[ "$(ip -4 route show)" = "$before" ] || fail "the route is not the one before: $(ip -4 route show)"

ip -4 route del default
: >$LEASES
if bash /keep 2>/tmp/err; then fail "it passed without a router"; fi
grep -q "names no router" /tmp/err || fail "it did not say why"
echo "ok"
TEST
