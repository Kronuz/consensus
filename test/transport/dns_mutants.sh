#!/usr/bin/env bash
# Seeds one fault into a copy of the transport headers, rebuilds the peers test against it
# and runs it: exits 0 when the test catches the fault (fails or hangs), 1 when it passes.
#   test/transport/dns_mutants.sh BUILD_DIR no-deadline|shared-thread|no-skip|wait-cached|lookup-per-dial|v6-only
#   test/transport/dns_mutants.sh --check DIR     applies every mutant into DIR, no build: fails when one does not apply
# BUILD_DIR is a configured Ninja build of this repository with the peers test built.
set -euo pipefail
if [[ ${1:-} == --check ]]; then
	mkdir -p "${2:?usage: dns_mutants.sh --check DIR}"
	failed=0
	for name in $(grep -oE '^[a-z0-9-]+\)' "$0" | tr -d ')'); do
		DNS_MUTANTS_CHECK=1 bash "$0" "$2" "$name" || failed=1
	done
	exit "$failed"
fi
root="$(cd "$(dirname "$0")/../.." && pwd)"
build="$(cd "${1:?usage: dns_mutants.sh BUILD_DIR MUTANT}" && pwd)"
name="${2:?usage: dns_mutants.sh BUILD_DIR MUTANT}"
# name -> file, then search/replace pairs (tab-separated).
case "$name" in
no-deadline) # a dial awaits its lookup with no deadline
	file=peers.h
	edits=($'auto timer = std::make_shared<asio::steady_timer>(executor_, route.answer_by);\tauto timer = std::make_shared<asio::steady_timer>(executor_, std::chrono::steady_clock::time_point::max());') ;;
shared-thread) # every lookup queues on one shared resolver thread, as asio's async_resolve does
	file=resolve.h
	edits=($'static constexpr std::size_t process_bound = 16;\tstatic constexpr std::size_t process_bound = 1;') ;;
no-skip) # a dial refused by the pin does not move the next dial past that address (N1)
	file=peers.h
	edits=($'skip_past(peer, dialed->endpoint);\t(void)0;') ;;
wait-cached) # a dial of a cached name waits for its lookup (N3)
	file=peers.h
	edits=($'if (!route.endpoints.empty() || !route.lookup)\tif (!route.lookup)') ;;
lookup-per-dial) # every dial starts a lookup, however recent the last (N4)
	file=peers.h
	edits=($'if (!route.lookup && route.answer_by <= now) {\tif (!route.lookup) {') ;;
v6-only) # the acceptor on :: is v6-only, as on FreeBSD by default (D63)
	file=peers.h
	edits=($'asio::ip::v6_only(false)\tasio::ip::v6_only(true)') ;;
*) echo "unknown mutant: $name" >&2; exit 2 ;;
esac
work="$build/dns-mutants/$name"
rm -rf "$work" && mkdir -p "$work" && cp -R "$root/include" "$work/include"
for edit in "${edits[@]}"; do
	python3 - "$work/include/consensus/transport/$file" "$edit" <<'PY'
import sys
path, edit = sys.argv[1], sys.argv[2]
search, replace = edit.split("\t", 1)
search, replace = search.replace("\\n", "\n"), replace.replace("\\n", "\n")
text = open(path).read()
if text.count(search) != 1:
    sys.exit("mutation point found %d times, not once: %s" % (text.count(search), search))
open(path, "w").write(text.replace(search, replace, 1))
PY
done
if [[ -n ${DNS_MUTANTS_CHECK:-} ]]; then rm -rf "$work"; exit 0; fi
commands=$(ninja -C "$build" -t commands consensus_transport_peers_test)
compile=$(grep -- '-c .*peers_test.cc' <<<"$commands")
link=$(grep -- '-o consensus_transport_peers_test' <<<"$commands" | tail -1)
object=$(sed -E 's/.* -o ([^ ]+) -c .*/\1/' <<<"$compile")
compile=$(sed -E "s# -MD -MT [^ ]+ -MF [^ ]+##; s# -o [^ ]+ -c # -o $work/peers_test.o -c #" <<<"$compile")
link="${link/$object/$work/peers_test.o}"
link="${link/-o consensus_transport_peers_test/-o $work/peers_test}"
cd "$build"
eval "${compile/ -I/ -I$work/include -I}" 2>"$work/build.log" || { echo "$name: build failed"; cat "$work/build.log"; exit 2; }
eval "$link" 2>>"$work/build.log" || { echo "$name: link failed"; cat "$work/build.log"; exit 2; }
"$work/peers_test" >"$work/test.log" 2>&1 &
pid=$!
for ((i = 0; i < 120; ++i)); do kill -0 "$pid" 2>/dev/null || break; sleep 1; done
kill -9 "$pid" 2>/dev/null || true
rc=0; wait "$pid" || rc=$?
tail -5 "$work/test.log"
if [[ $rc -ne 0 ]]; then echo "$name: caught (exit $rc)"; exit 0; fi
echo "$name: NOT caught"; exit 1
