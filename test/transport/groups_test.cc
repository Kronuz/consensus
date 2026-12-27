// The host transport over loopback with the TLS fixture, every loop on its own thread:
//   threads  two hosts of 4 loops exchange 64 groups' frames both ways: each arrives on its
//            group's loop, in order, batched per loop and posted once per read (run under TSan)
//   credit   a group whose loop is stalled holds only its own window; another group's
//            heartbeats go on
//   reader   reader_test: a group with full admission for 3 s, whose frames are refused, never
//            delays another group's heartbeat on the same loop past the 1,000 ms election timeout
//   upload   a maximal upload (2 MiB appends of 1 MiB commands) to a reader throttled to 40 MB/s
//            never delays another group's heartbeat or vote past the election timeout, or past 1.6
//            windows of the reader's measured delivery time when the runner slows it
//   driver   three Drivers' Sinks over the transport: a three-voter group elects, commits and
//            survives a peer's restart; then slow-sync
//   slow-sync a follower's journal operation held 6 s on a loop that also carries its links: no
//            peer is lost, the leader keeps its term, commits go on (run by driver too)
//   refill   credit comes back: for refused frames, and with a new connection after the
//            receiver restarts with the window full
//   identity the per-frame rule and the group-open exchange over the wire: each refusal, with
//            the receiver's counters; a refused group opens once stored; a store opens it again
//   joiner   frame_admission: a joiner (empty membership) catches up as a learner and is promoted
//   lagging  frame_admission: a follower that missed a voter's addition catches up from it
//   leftover a read that fails partway hands its frames over under its own connection
//   reconnect a peer's open holds on its connection only: on the next one, its frames are refused
//            until it opens the group again
//   backlog  credit owed while the connection cannot send merges per group and comes back whole
//   relayout a host restarted with another L serves every group from its new loop
//   scan     the groups a feed visits per frame stay constant at 100, 1,000 and 10,000 groups
//   order    control first, round robin across ready groups and per-group credit, as values
//   fetch-alongside-consensus  rounds of four 8 MiB lane fetches both ways through 1 MiB budgets
//            while the group commits: each fetch exact, each commit within 2 s, the leader's term kept
//   fetch-alongside-leader-sync  the same with the leader's next sync held 6 s: it may lose the
//            term (its Core does not drive while its persistence is out), and the rest holds
//   install  a follower cut off while the leader checkpoints past it installs the leader's image
//            (three chunks, as transfer frames on Bulk), validated and activated, then applies
//            entries past its boundary (consensus-driver-install A1)
//   rotate-sender, rotate-receiver  consensus-rotate C11: install's transfer of a 64 MiB image, a
//            call held on the same Bulk link, and a rotating reload at the leader (the sender) or
//            at the follower (the receiver) mid-transfer: the image activated is byte-equal, every
//            transfer frame sent is delivered once, refused and malformed 0 at the receiver, no
//            node's term changes, the held call ok (control: rotate-drained-abort)
//   rotate-held  N14: rotate-receiver with node 3's Bulk connections made before the rotate
//            reading nothing from it until its replacement link is up and 200 ms more, so the
//            leader's frames in flight on the old link are unread while both links are up:
//            refused 0, every frame once (control: groups-follow-new)
// A timing case the host stalled (a 250 ms oversleep) runs again, at most twice. Each step prints
// as it starts; a case still running after 100 s prints its step, which loops stopped turning
// and every thread's stack, then exits 3.
//   consensus_transport_groups_test <fixture dir> case

#include "groups_test_support.h"
#include "groups_test_probes.h"

using namespace groups_test_detail;

void fetch_alongside(std::uint64_t leader_sync = 0);

int main(int argc, char **argv) {
	if (argc != 3) {
		std::fprintf(stderr, "usage: %s <fixture dir> threads|credit|reader|upload|driver|slow-sync|refill|identity|joiner|lagging|leftover|reconnect|backlog|owe-order|receive-bound|relayout|scan|order|fetch-alongside-consensus|fetch-alongside-leader-sync|install|rotate-sender|rotate-receiver|rotate-held|budgets|post-bound\n", argv[0]);
		return 2;
	}
#ifndef SO_NOSIGPIPE
	std::signal(SIGPIPE, SIG_IGN);
#endif
#ifdef __linux__
	::prctl(PR_SET_PTRACER, PR_SET_PTRACER_ANY);  // the watchdog's gdb attaches to its parent
#endif
	std::setvbuf(stdout, nullptr, _IOLBF, 0);  // what ran reaches the log of a run that is killed
	fixture = argv[1];
	const std::string which = argv[2];
	// Under ctest's 120 s, and 240 s for the cases that elect and change membership more than once.
	const bool long_case = which == "joiner" || which == "lagging" || which == "relayout" || which == "install" || which.starts_with("rotate-");
	Watchdog watchdog(long_case ? 220s : 100s);
	if (which == "threads")
		threads();
	else if (which == "credit")
		timed("credit", credit);
	else if (which == "reader")
		timed("reader", reader);
	else if (which == "upload")
		timed("upload", upload);
	else if (which == "driver")
		driver(), quiescent(), quiescent_fence(), slow_sync();
	else if (which == "slow-sync")
		slow_sync();
	else if (which == "refill")
		refill();
	else if (which == "identity")
		identity();
	else if (which == "leftover")
		leftover();
	else if (which == "reconnect")
		reconnect();
	else if (which == "backlog")
		backlog();
	else if (which == "owe-order")
		owe_order();
	else if (which == "receive-bound")
		receive_bound();
	else if (which == "fetch-alongside-consensus")
		fetch_alongside();
	else if (which == "fetch-alongside-leader-sync")
		fetch_alongside(6'000);
	else if (which == "joiner")
		joiner();
	else if (which == "lagging")
		lagging();
	else if (which == "relayout")
		relayout();
	else if (which == "scan")
		scan();
	else if (which == "order")
		order();
	else if (which == "install")
		install();
	else if (which == "rotate-sender")
		rotate_install("rotate-sender", false, false);
	else if (which == "rotate-receiver")
		rotate_install("rotate-receiver", true, false);
	else if (which == "rotate-held")
		rotate_install("rotate-held", true, true);
	else if (which == "budgets")
		budgets();
	else if (which == "post-bound")
		post_bound();
	else
		return 2;
	std::printf("%s: ok\n", which.c_str());
	return 0;
}
