#!/usr/bin/env bash
# Builds and runs test/read_lease_test.cc with consensus_follower_read_test's compile and link
# commands, until it has a target of its own.
#   test/read_lease.sh BUILD_DIR [CASE|all]   (BUILD_DIR configured with Ninja)
set -euo pipefail
build="${1:?usage: read_lease.sh BUILD_DIR [CASE|all]}"
cmake --build "$build" --target consensus_follower_read_test
ninja -C "$build" -t commands consensus_follower_read_test | grep 'follower_read_test' | tail -2 | sed 's/follower_read_test/read_lease_test/g' > "$build/read_lease.cmds"
mkdir -p "$build/CMakeFiles/consensus_read_lease_test.dir/test"
(cd "$build" && bash -e read_lease.cmds)
"$build/consensus_read_lease_test" "${2:-all}"
