#!/usr/bin/env bash
# Break the raidkv cluster from deploy/docker-compose.yml on purpose.
#
#   deploy/chaos.sh up [async|sync]     build and start primary + backup
#   deploy/chaos.sh down                stop and delete both nodes and their data
#   deploy/chaos.sh status              who is running, paused or cut off
#
#   deploy/chaos.sh kill <node>         kill -9: the process dies, its disk stays
#   deploy/chaos.sh start <node>        start a killed node again
#   deploy/chaos.sh pause <node>        SIGSTOP: alive but frozen, answers nothing
#   deploy/chaos.sh unpause <node>
#
#   deploy/chaos.sh partition           primary and backup can no longer reach each
#                                       other; the host can still reach both
#   deploy/chaos.sh netem <node> <args> slow or lossy network out of a node, e.g.
#                                       netem backup delay 100ms
#                                       netem primary loss 20%
#   deploy/chaos.sh heal                undo partition and netem on both nodes
#
#   deploy/chaos.sh logs <node>
#
# <node> is primary or backup. From the host, the primary is 127.0.0.1:7000
# and the backup 127.0.0.1:7001.
set -euo pipefail

SELF=$(realpath "$0")
cd "$(dirname "$SELF")"
compose() { docker compose -f docker-compose.yml "$@"; }

PRIMARY_IP=172.28.0.10
BACKUP_IP=172.28.0.11

node() {
	case "${1:-}" in
	primary | backup) echo "$1" ;;
	*)
		echo "want a node: primary or backup, got '${1:-}'" >&2
		exit 2
		;;
	esac
}

other_ip() {
	if [ "$1" = primary ]; then echo "$BACKUP_IP"; else echo "$PRIMARY_IP"; fi
}

# Run a command as root inside a node.
in_node() {
	local n=$1
	shift
	compose exec -T "$n" "$@"
}

heal_node() {
	local n=$1
	in_node "$n" iptables -F INPUT
	in_node "$n" iptables -F OUTPUT
	in_node "$n" tc qdisc del dev eth0 root 2>/dev/null || true
}

cmd=${1:-}
shift || true

case "$cmd" in
up)
	REPLICATION=${1:-async} compose up -d --build
	echo "replication: ${1:-async}; primary 127.0.0.1:7000, backup 127.0.0.1:7001"
	;;
down)
	compose down -v
	;;
status)
	compose ps -a --format 'table {{.Service}}\t{{.State}}\t{{.Status}}'
	for n in primary backup; do
		if [ "$(compose ps -q --status running "$n")" ]; then
			echo "--- $n"
			in_node "$n" iptables -S INPUT | grep -- '-j DROP' || echo "no partition"
			in_node "$n" tc qdisc show dev eth0 | grep netem || echo "no netem"
		fi
	done
	;;
kill)
	n=$(node "${1:-}")
	compose kill -s SIGKILL "$n"
	;;
start)
	n=$(node "${1:-}")
	compose start "$n"
	;;
pause)
	n=$(node "${1:-}")
	compose pause "$n"
	;;
unpause)
	n=$(node "${1:-}")
	compose unpause "$n"
	;;
partition)
	# Drop both directions on both sides, so neither node hears the other.
	for n in primary backup; do
		ip=$(other_ip "$n")
		in_node "$n" iptables -A INPUT -s "$ip" -j DROP
		in_node "$n" iptables -A OUTPUT -d "$ip" -j DROP
	done
	echo "primary and backup are cut off from each other"
	;;
netem)
	n=$(node "${1:-}")
	shift
	[ $# -gt 0 ] || {
		echo "want netem args, e.g. delay 100ms or loss 20%" >&2
		exit 2
	}
	in_node "$n" tc qdisc replace dev eth0 root netem "$@"
	echo "$n: netem $*"
	;;
heal)
	for n in primary backup; do
		heal_node "$n"
	done
	echo "network back to normal"
	;;
logs)
	n=$(node "${1:-}")
	compose logs --no-log-prefix "$n"
	;;
*)
	sed -n '2,25p' "$SELF" | sed 's/^# \{0,1\}//'
	exit 2
	;;
esac
