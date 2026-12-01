#!/usr/bin/env bash
# Pipelined proposals' commits per second (docs/perf/driver-pipeline.md), from a checkout's root:
#   driver-pipeline.sh build-macos|build-linux|macos|linux|smoke-linux [BEFORE]
# Builds consensus_driver_pipeline_bench twice: "after" from HEAD, "before" from HEAD with
# include/ from BEFORE (default deb12f7, main when the quest started), so both run the same
# bench. `macos` runs the rows here, `linux` in the Linux gate VM (real fdatasync on its virtio
# disk); `build-*` builds both arms there (a light job), and a measuring job finds them built. Each row
# runs the arms interleaved: before, after, then after again (the A/A).
set -euo pipefail
what=$1
before=${2:-deb12f7}
root=$PWD
work=$root/build-driver-pipeline
VM="${FLOW_VM:-$HOME/.scratch/vm-document-gate/vm.sh} linux"
key=$(git rev-parse HEAD:include HEAD:test/driver_pipeline_test.cc HEAD:CMakeLists.txt "$before:include" | shasum | cut -c1-12)

tree() {  # ARM DIR: the arm's source tree
	rm -rf "$2"; mkdir -p "$2"
	git archive HEAD | tar -x -C "$2"
	if [[ $1 == before ]]; then rm -rf "$2/include"; git archive "$before" include | tar -x -C "$2"; fi
}
build_here() {
	for arm in before after; do
		[[ -x $work/$key/$arm/bin ]] && continue
		tree $arm "$work/$key/$arm/src"
		cmake -S "$work/$key/$arm/src" -B "$work/$key/$arm/build" -G Ninja -DCMAKE_BUILD_TYPE=Release >/dev/null
		ninja -C "$work/$key/$arm/build" consensus_driver_pipeline_bench >"$work/$key/$arm/ninja.log" 2>&1 || { tail -40 "$work/$key/$arm/ninja.log"; exit 1; }
		cp "$work/$key/$arm/build/consensus_driver_pipeline_bench" "$work/$key/$arm/bin"
	done
}
# The rows: depth 1, 4 and 16 at 4 KiB and 64 KiB commands, 64 callers, 3 s after a 1 s warm-up.
ROWS='
for bytes in 4096 65536; do
	for depth in 1 4 16; do
		for arm in before after aa; do
			echo -n "$arm: "; $BIN/${arm/aa/after}/bin bench $DATA $depth 3 $bytes 64
		done
	done
done'
# smoke-linux: one short row per arm, to prove the VM harness (not a measurement).
SMOKE='for arm in before after; do echo -n "$arm: "; $BIN/$arm/bin bench $DATA 4 1 4096 16; done'

case $what in
build-macos) build_here; exit 0;;
macos) build_here; echo "macOS $(sw_vers -productVersion) $(uname -m), key $key"; BIN=$work/$key DATA=$work/data bash -c "$ROWS"; exit 0;;
build-linux|linux) ;;
smoke-linux) ROWS=$SMOKE;;
*) echo "usage: driver-pipeline.sh build-macos|build-linux|macos|linux|smoke-linux [BEFORE]" >&2; exit 2;;
esac

# The VM: started if stopped, and stopped again by the job that started it.
marker=$HOME/.scratch/driver-pipeline-vm-started
started=0
if [[ $($VM status) != running ]]; then touch "$marker"; $VM start; fi
[[ -f $marker ]] && started=1
cleanup() { if ((started)); then $VM stop; rm -f "$marker"; fi; }
trap cleanup EXIT
trap 'exit 143' INT TERM
for _ in $(seq 60); do $VM ssh true 2>/dev/null && break; sleep 5; done
remote=consensus-pipeline/$key
for arm in before after; do
	if ! $VM ssh "test -x ~/$remote/$arm/bin"; then
		tree $arm "$work/vm-src"
		tar -C "$work/vm-src" -cf - . | $VM ssh "rm -rf ~/$remote/$arm && mkdir -p ~/$remote/$arm/src && tar -xf - -C ~/$remote/$arm/src"
		$VM ssh "set -e; cd ~/$remote/$arm; cmake -S src -B build -G Ninja -DCMAKE_BUILD_TYPE=Release >/dev/null; ninja -C build consensus_driver_pipeline_bench >ninja.log 2>&1 || { tail -40 ninja.log; exit 1; }; cp build/consensus_driver_pipeline_bench bin"
	fi
done
[[ $what == build-linux ]] && exit 0
$VM ssh "echo \"Linux \$(uname -r) \$(nproc) CPUs, key $key\"; BIN=~/$remote DATA=~/pipeline-data bash -c '$ROWS'"
