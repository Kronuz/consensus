// Groups cases on consensus over the transport: the Driver's groups, an install and quiescence
#include "groups_test_support.h"
#include "groups_test_cluster.h"

using namespace groups_test_detail;

// A3 of transport-groups: three nodes of 2 loops; two groups elect and commit, the first
// group's leader restarts, and both commit again.
void driver() {
	const std::vector<GroupId> groups{groups_on(2, 0, 1)[0], groups_on(2, 1, 1)[0]};  // one on each loop
	Cluster c("driver", groups);
	for (NodeId n = 1; n <= 3; ++n)
		c.start(n, 2);
	auto all = c.of({1, 2, 3});
	for (auto g : groups) {
		step("driver: group " + std::to_string(g) + " elects and commits");
		const bool ok = commit_everywhere(all, g, "before-" + std::to_string(g), 30'000);
		std::printf("driver: group %llu elected and committed on all three nodes: %s\n", (unsigned long long)g, ok ? "yes" : "NO");
		assert(ok);
	}
	NodeId restarted = c.leader({1, 2, 3}, groups[0]);
	restarted = restarted ? restarted : 1;
	std::map<GroupId, Index> ended;  // each group's log end on that node as it stops
	for (auto g : groups)
		ended[g] = c.nodes[restarted]->state(g)->last;
	step("driver: node " + std::to_string(restarted) + " restarts");
	c.start(restarted, 2);
	// strata reads state().last as the recovered log end the moment recover returns.
	for (auto g : groups) {
		std::printf("driver: group %llu's log ended at %llu on node %llu; recover returned with last %llu\n", (unsigned long long)g,
					(unsigned long long)ended[g], (unsigned long long)restarted, (unsigned long long)c.nodes[restarted]->recovered.at(g));
		assert(ended[g] && c.nodes[restarted]->recovered.at(g) == ended[g]);
	}
	all = c.of({1, 2, 3});
	for (auto g : groups) {
		step("driver: group " + std::to_string(g) + " commits again");
		const bool ok = commit_everywhere(all, g, "after-" + std::to_string(g), 30'000);
		auto s = c.nodes[restarted]->state(g);
		std::printf("driver: after node %llu's restart (group %llu's leader), group %llu committed on all three: %s (node %llu term %llu, committed %llu)\n",
					(unsigned long long)restarted, (unsigned long long)groups[0], (unsigned long long)g, ok ? "yes" : "NO",
					(unsigned long long)restarted, s ? (unsigned long long)s->term : 0ull, s ? (unsigned long long)s->committed : 0ull);
		assert(ok);
	}
}

// consensus-driver-install A1 over the host transport: node 3 is cut off while 1 and 2 commit
// and checkpoint; healed, it installs the leader's image and applies entries past its boundary.
void install() {
	snapshots = true;
	const GroupId g = groups_on(2, 1, 1)[0];
	Cluster c("install", {g});
	for (NodeId n = 1; n <= 3; ++n)
		c.start(n, 2);
	step("install: the group elects and commits");
	bool ok = commit_everywhere(c.of({1, 2, 3}), g, "a", 60'000);
	step("install: node 3 is cut off; 1 and 2 commit and checkpoint");
	cut = 3;
	for (int k = 0; ok && k < 12; ++k)
		ok = commit_everywhere(c.of({1, 2}), g, "b" + std::to_string(k), 30'000);
	ok = ok && checkpoint(*c.nodes[1], g) && checkpoint(*c.nodes[2], g);
	const auto behind = c.nodes[3]->state(g)->applied;
	const auto boundary = c.nodes[c.leader({1, 2}, g)]->state(g)->applied;
	step("install: the cut heals; node 3 installs");
	cut = 0;
	ok = ok && commit_everywhere(c.of({1, 2, 3}), g, "c", 60'000);
	auto s = c.nodes[3]->state(g);
	std::vector<std::string> three, leader;
	{
		std::lock_guard hold(c.nodes[3]->mutex);
		three = c.nodes[3]->applied[g];
	}
	{
		auto &l = *c.nodes[c.leader({1, 2, 3}, g)];
		std::lock_guard hold(l.mutex);
		leader = l.applied[g];
	}
	const auto frames = c.nodes[1]->transfer_frames + c.nodes[2]->transfer_frames + c.nodes[3]->transfer_frames;
	std::printf("install: node 3 at %llu behind the checkpoint at %llu installed it (%d validations, %d activations, %llu transfer frames) and applied past it: %s (applied %llu, state equal to the leader's: %d)\n",
				(unsigned long long)behind, (unsigned long long)boundary, c.nodes[3]->validations.load(), c.nodes[3]->activations.load(),
				(unsigned long long)frames, ok ? "yes" : "NO", s ? (unsigned long long)s->applied : 0ull, int(three == leader));
	for (NodeId id = 1; id <= 3; ++id) {
		auto &n = *c.nodes[id];
		std::uint64_t refused = 0, unopened = 0, dropped = 0, malformed = 0;
		for (std::uint32_t k = 0; k != n.host.loops.size(); ++k) {
			const auto &t = n.host.transport->stats(k);
			refused += t.refused, unopened += t.unopened, dropped += t.dropped, malformed += t.malformed;
		}
		const auto k = n.host.transport->loop_of_group(g);
		const auto lost = n.host.loops[k]->at([&] { return n.per[k]->driver->dropped(g); });
		std::printf("install: node %llu: %llu transfer frames sent; the transport refused %llu, unopened %llu, dropped %llu, malformed %llu; the Driver dropped %llu\n",
					(unsigned long long)id, (unsigned long long)n.transfer_frames.load(), (unsigned long long)refused, (unsigned long long)unopened,
					(unsigned long long)dropped, (unsigned long long)malformed, (unsigned long long)lost);
	}
	assert(ok && behind < boundary && c.nodes[3]->activations == 1 && s && s->applied > boundary && three == leader && frames >= 6);
}

// Quiescence A2: three nodes of 2 loops, groups at rest arm no timer; the leaders' node stops,
// and the transport's node-pair detector (its Control connection's end) raises LeaderGone at
// every group following a leader there, which elect within their timeout and commit again.
void quiescent() {
	const std::vector<GroupId> groups{groups_on(2, 0, 1)[0], groups_on(2, 1, 1)[0]};
	Cluster c("quiescent", groups);
	for (NodeId n = 1; n <= 3; ++n)
		c.start(n, 2, {1, 2, 3}, true);
	auto all = c.of({1, 2, 3});
	for (auto g : groups) {
		step("quiescent: group " + std::to_string(g) + " elects and commits");
		const bool ok = commit_everywhere(all, g, "before-" + std::to_string(g), 30'000);
		std::printf("quiescent: group %llu committed on all three nodes: %s\n", (unsigned long long)g, ok ? "yes" : "NO");
		assert(ok);
	}
	// Both groups led from one node, so its stop leaves every group leaderless.
	step("quiescent: both groups led from one node");
	NodeId gone = c.leader({1, 2, 3}, groups[0]);
	for (int tries = 0; c.leader({1, 2, 3}, groups[1]) != gone && tries < 20; ++tries) {
		const NodeId from = c.leader({1, 2, 3}, groups[1]);
		if (from)
			c.nodes[from]->call(groups[1], [g = groups[1], gone](Driver<GroupSink> *d) { return transferring(d, g, gone); }, 5s);
		std::this_thread::sleep_for(100ms);
	}
	assert(gone && c.leader({1, 2, 3}, groups[1]) == gone);
	step("quiescent: every replica rests");
	const bool rested = until([&] {
		for (NodeId n = 1; n <= 3; ++n)
			for (auto g : groups)
				if (auto s = c.nodes[n]->state(g); !s || !s->resting)
					return false;
		return true;
	}, 10'000);
	std::printf("quiescent: every replica of both groups at rest: %s\n", rested ? "yes" : "NO");
	assert(rested);
	std::map<GroupId, Term> terms;
	for (auto g : groups)
		terms[g] = c.nodes[gone]->state(g)->term;
	// At rest nothing elects: a follower's election timer does not run.
	std::this_thread::sleep_for(3s);
	for (auto g : groups)
		for (NodeId n = 1; n <= 3; ++n) {
			auto s = c.nodes[n]->state(g);
			assert(s && s->term == terms[g] && s->resting && "nothing moves at rest past an election timeout");
		}
	step("quiescent: node " + std::to_string(gone) + " stops");
	std::vector<NodeId> rest;
	for (NodeId n = 1; n <= 3; ++n)
		if (n != gone)
			rest.push_back(n);
	const auto stopped = steady::now();
	c.nodes[gone].reset();
	for (auto g : groups) {
		const bool elected = until([&] {
			for (auto n : rest)
				if (auto s = c.nodes[n]->state(g); s && s->role == Role::Leader && s->term > terms[g])
					return true;
			return false;
		}, 10'000);
		std::printf("quiescent: group %llu elected a new leader %llu ms after node %llu stopped: %s\n", (unsigned long long)g,
					(unsigned long long)ms_since(stopped), (unsigned long long)gone, elected ? "yes" : "NO");
		assert(elected);
		// Election timeout (2 s here) and a round, plus the stop itself and this poll.
		assert(ms_since(stopped) < 5'000 && "within the election timeout");
	}
	std::uint64_t reported = 0;
	for (auto n : rest)
		for (std::uint32_t k = 0; k != 2; ++k)
			reported += c.nodes[n]->host.transport->stats(k).gone;
	std::printf("quiescent: node-gone reports on the other two hosts' loops: %llu\n", (unsigned long long)reported);
	auto two = c.of({rest[0], rest[1]});
	for (auto g : groups) {
		step("quiescent: group " + std::to_string(g) + " commits on the other two");
		const bool ok = commit_everywhere(two, g, "after-" + std::to_string(g), 30'000);
		std::printf("quiescent: group %llu committed on the other two: %s\n", (unsigned long long)g, ok ? "yes" : "NO");
		assert(ok);
	}
}

// Quiescence: the leader's group fences at rest while its node stays up, so no node-pair report
// fires; its Driver sends Gone, and the followers elect within their timeout.
void quiescent_fence() {
	const GroupId g = groups_on(2, 0, 1)[0];
	Cluster c("quiescent-fence", {g});
	for (NodeId n = 1; n <= 3; ++n)
		c.start(n, 2, {1, 2, 3}, true);
	step("quiescent fence: the group elects, commits and rests");
	const bool ok = commit_everywhere(c.of({1, 2, 3}), g, "before", 30'000);
	assert(ok);
	const bool rested = until([&] {
		for (NodeId n = 1; n <= 3; ++n)
			if (auto s = c.nodes[n]->state(g); !s || !s->resting)
				return false;
		return true;
	}, 10'000);
	std::printf("quiescent fence: every replica at rest: %s\n", rested ? "yes" : "NO");
	assert(rested);
	const NodeId leader = c.leader({1, 2, 3}, g);
	const auto at = c.nodes[leader]->state(g);
	assert(leader && at);
	// The leader's application holds a command out, the followers apply it and rest, then the
	// leader's application fails at it: its group fences.
	step("quiescent fence: node " + std::to_string(leader) + "'s application holds a command, the followers rest");
	auto &node = *c.nodes[leader];
	const auto k = node.host.transport->loop_of_group(g);
	node.hold_apply = true;
	node.host.post(k, [&node, k, g] { task::spawn(task::scheduler_ref::of(node.host.loops[k]->scheduler), proposing(node.per[k]->driver.get(), g, "held"), [](std::exception_ptr) {}); });
	const bool held = until([&] {
		if (!node.held)
			return false;
		for (NodeId n = 1; n <= 3; ++n)
			if (n != leader)
				if (auto s = c.nodes[n]->state(g); !c.nodes[n]->has(g, "held") || !s || !s->resting)
					return false;
		return true;
	}, 10'000);
	std::printf("quiescent fence: the followers applied the held command and rest: %s\n", held ? "yes" : "NO");
	assert(held);
	step("quiescent fence: the leader's group fences on node " + std::to_string(leader));
	const auto fenced = steady::now();
	node.host.post(k, [&node, k, g, through = Index(node.held)] { node.per[k]->driver->application_failed(g, through, "the test fails the application"); });
	const bool elected = until([&] {
		for (NodeId n = 1; n <= 3; ++n)
			if (auto s = n == leader ? std::nullopt : c.nodes[n]->state(g); s && s->role == Role::Leader && s->term > at->term)
				return true;
		return false;
	}, 10'000);
	std::uint64_t reported = 0;
	for (NodeId n = 1; n <= 3; ++n)
		for (std::uint32_t l = 0; l != 2; ++l)
			reported += c.nodes[n]->host.transport->stats(l).gone;
	std::printf("quiescent fence: a follower elected %llu ms after the fence: %s; node-gone reports %llu\n", (unsigned long long)ms_since(fenced),
				elected ? "yes" : "NO", (unsigned long long)reported);
	assert(elected && "Gone elects without a node-pair report");
	assert(reported == 0 && "the leader's node stayed up");
	assert(ms_since(fenced) < 5'000 && "within the election timeout");
}
