#!/bin/bash
# DIAG (hunt-rotate-held-tsan, removed before landing): held-caller and held-server 3 times each,
# alone and pinned, then beside nproc-1 CPU burners, unpinned and pinned (burners off cpus 0-1).
B=$1
T=$B/consensus_transport_rotate_test
nproc; lscpu | grep -E 'Model name|^CPU\(s\)|Thread|Core'
run() {
	for c in held-caller held-server; do for i in 1 2 3; do
		echo "== $1 $c run $i"
		"$T" "$B/tls-fixture" $c | grep -E "^diag|p99|slowest|FAILED|took"
	done; done
}
run alone
ROTATE_DIAG_PIN=1 run alone-pinned
n=$(( $(nproc) - 1 ))
burn() { for i in $(seq 1 "$n"); do $1 sh -c 'while :; do :; done' & done; }
burn ""; run burners; kill $(jobs -p); wait 2>/dev/null
burn "taskset -c 2-$(( $(nproc) - 1 ))"; ROTATE_DIAG_PIN=1 run burners-pinned; kill $(jobs -p); wait 2>/dev/null
exit 0
