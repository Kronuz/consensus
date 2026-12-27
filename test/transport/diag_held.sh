#!/bin/bash
# DIAG (hunt-rotate-held-tsan, removed before landing): held-caller and held-server, each run 1
# with the connections' I/O log around the drain's slowest echo, alone and pinned.
B=$1
T=$B/consensus_transport_rotate_test
nproc; lscpu | grep -E 'Model name'; uname -r; sysctl net.ipv4.tcp_autocorking net.ipv4.tcp_wmem net.ipv4.tcp_rmem net.core.default_qdisc 2>/dev/null
run() {
	for c in held-caller held-server; do for i in 1 2 3; do
		echo "== $1 $c run $i"
		if [ $i = 1 ]; then DIAG_CONN=1 "$T" "$B/tls-fixture" $c; else "$T" "$B/tls-fixture" $c; fi | grep -E "^diag|p99|slowest|FAILED|took"
	done; done
}
run alone
ROTATE_DIAG_PIN=1 run alone-pinned
exit 0
