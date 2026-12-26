#!/usr/bin/env bash
# Builds the binaries of the restructured classes Release with LTO at a base checkout and here,
# and diffs each binary's function sizes (cpp-libraries tools/fnsizes.sh, sorted by name). Fails
# when any function's size differs. The split proof of docs/dev/splits.md:
#   docs/dev/fnsizes_diff.sh BASE_CHECKOUT CPP_LIBRARIES [TARGET...]
set -euo pipefail
here=$PWD
base=${1:?usage: fnsizes_diff.sh BASE_CHECKOUT CPP_LIBRARIES [TARGET...]}
fn=${2:?usage: fnsizes_diff.sh BASE_CHECKOUT CPP_LIBRARIES [TARGET...]}/tools/fnsizes.sh
shift 2
targets=("$@")
[ ${#targets[@]} = 0 ] && targets=(consensus_simulation_test consensus_consensus_test consensus_worker_test consensus_driver_test consensus_driver_close_test consensus_transport_groups_test consensus_transport_rpc_host_test)
work=$here/build-fnsizes
out=$work/tables
rm -rf "$out" && mkdir -p "$out"
cfg=(-G Ninja -DCMAKE_BUILD_TYPE=Release -DCMAKE_INTERPROCEDURAL_OPTIMIZATION=ON -DFETCHCONTENT_BASE_DIR="$work/fc")
for side in base head; do
	src=$here
	[ "$side" = base ] && src=$base
	cmake -S "$src" -B "$work/build-$side" "${cfg[@]}" >"$out/$side.configure.log"
	cmake --build "$work/build-$side" -j4 --target "${targets[@]}" >"$out/$side.build.log"
done
changed=0
for name in "${targets[@]}"; do
	"$fn" "$work/build-base/$name" | sort -t$'\t' -k3 >"$out/$name.base"
	"$fn" "$work/build-head/$name" | sort -t$'\t' -k3 >"$out/$name.head"
	if diff "$out/$name.base" "$out/$name.head" >"$out/$name.diff"; then
		echo "$name: $(wc -l <"$out/$name.head") functions, none changed size"
	else
		changed=1
		echo "== $name: $(grep -c '^<' "$out/$name.diff") rows differ"
		head -60 "$out/$name.diff"
	fi
done
echo "binaries compared: ${#targets[@]}"
[ "$changed" = 0 ] && echo "no function changed size"
exit "$changed"
