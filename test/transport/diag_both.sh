#!/bin/bash
# DIAG (hunt-rotate-stream-both, removed before landing): stream-both N times alone, then beside
# CPU burners; every failing run's whole output and trace.
B=$1
T=$B/consensus_transport_rotate_test
nproc
run() {
	local fails=0
	for i in $(seq 1 ${N:-30}); do
		if ! DIAG_LINKS=1 "$T" "$B/tls-fixture" stream-both > out.txt 2>&1 || grep -q FAILED out.txt; then
			fails=$((fails + 1))
			echo "== $1 run $i FAILED"
			cat out.txt
		fi
	done
	echo "== $1: $fails of ${N:-30} failed"
	grep -h "Bulk links\|DIAG failed" out.txt
}
run alone
for c in $(seq 1 $(nproc)); do (while :; do :; done) & done
run loaded
kill $(jobs -p) 2>/dev/null
exit 0
