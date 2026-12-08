#!/usr/bin/env bash
# flow_bench gap's 2 MiB rows (Control and Bulk lanes) at two builds, interleaved run by run: what
# node 1's transport dropped ("leader dropped") in each run, and each arm's total. Fails when the
# second build dropped any. Each build holds consensus_flow_bench (bench/flow_bench.cmake) and its
# tls-fixture.
#   bench/gap_drops.sh BEFORE_BUILD AFTER_BUILD [RUNS] [SECONDS]
set -euo pipefail
builds=("$1" "$2")
arms=(before after)
runs="${3:-10}" seconds="${4:-3}"
total=(0 0)
for i in $(seq "$runs"); do
	for lane in control bulk; do
		for a in 0 1; do
			b="${builds[$a]}"
			out=$("$b/consensus_flow_bench" gap "$b/tls-fixture" "$lane" 2097152 "$seconds")
			dropped=$(echo "$out" | sed -n 's/.*leader dropped \([0-9]*\).*/\1/p')
			rate=$(echo "$out" | sed -n 's/.*data \([0-9.]*\) MB\/s.*/\1/p')
			total[$a]=$((total[$a] + dropped))
			echo "run $i lane $lane ${arms[$a]}: leader dropped $dropped, data $rate MB/s"
		done
	done
done
echo "leader dropped over $runs runs x 2 lanes: before ${total[0]}, after ${total[1]}"
test "${total[1]}" = 0
