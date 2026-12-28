#!/usr/bin/env bash
# Puts the server's default route back when it is gone. After a long stall the
# network lease can run out, and the server may come back with its address but
# without the route, so nothing outside its own network reaches it.
#
# A timer runs this every minute. It changes nothing while there is a route.
#
# Install on the indexer server, from this directory:
#   sudo install -m 755 keep-default-route.sh /usr/local/bin/tn-keep-default-route
#   sudo install -m 644 tn-keep-default-route.service tn-keep-default-route.timer /etc/systemd/system/
#   sudo systemctl daemon-reload && sudo systemctl enable --now tn-keep-default-route.timer
set -euo pipefail
PATH=/usr/sbin:/sbin:$PATH

interface=${INTERFACE:-eth0}
leases=${LEASES:-/var/lib/dhclient/dhclient--$interface.lease}

if [ -n "$(ip -4 route show default)" ]; then
	exit 0
fi
# The router the network named last: "  option routers 172.31.0.1;"
router=$(sed -nE 's/^ *option routers ([0-9.]+).*/\1/p' "$leases" | tail -n 1)
if [ -z "$router" ]; then
	echo "no default route, and $leases names no router" >&2
	exit 1
fi
ip -4 route add default via "$router" dev "$interface"
echo "the default route was gone and is back, via $router"
