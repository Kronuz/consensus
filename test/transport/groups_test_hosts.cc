// Groups cases on hosts and connections: a joiner, a lagging follower, relayout, identity, leftover frames and reconnects
#include "groups_test_support.h"
#include "groups_test_cluster.h"

using namespace groups_test_detail;

Membership with_learner(Membership m, NodeId incarnation) {
	m.members.push_back({incarnation, incarnation, MemberRole::Learner});
	m.next_incarnation = std::max(m.next_incarnation, incarnation + 1);
	return m;
}
Membership promoted(Membership m, NodeId incarnation) {
	for (auto &x : m.members)
		if (x.incarnation == incarnation)
			x.role = MemberRole::Voter;
	return m;
}
// Adds incarnation 4 (on node 4, a joiner) as a learner through `leader`, waits until it applied
// `seen`, then promotes it: false, naming the step, when one fails.
bool add_voter_4(Cluster &c, NodeId leader, GroupId g, const std::string &seen, const char *name) {
	step(std::string(name) + ": node " + std::to_string(leader) + " adds incarnation 4 as a learner");
	if (!c.nodes[leader]->call(g, [g, m = with_learner(c.membership(leader, g), 4)](Driver<GroupSink> *d) { return changing(d, g, m); }, 10s))
		return std::printf("%s: adding learner 4 did not commit\n", name), false;
	step(std::string(name) + ": learner 4 catches up");
	if (!until([&] { return c.nodes[4]->has(g, seen); }, 30'000)) {
		auto s = c.nodes[4]->state(g);
		const auto &t = c.nodes[4]->host.transport;
		std::uint64_t spoofed = 0, unopened = 0;
		for (std::uint32_t k = 0; k != c.nodes[4]->host.loops.size(); ++k)
			spoofed += t->stats(k).spoofed, unopened += t->stats(k).unopened;
		return std::printf("%s: learner 4 never caught up (committed %llu, members %zu, spoofed %llu, unopened %llu)\n", name,
						   s ? (unsigned long long)s->committed : 0ull, s ? s->membership.members.size() : 0, (unsigned long long)spoofed,
						   (unsigned long long)unopened),
			   false;
	}
	// D3 (c) refuses the promotion as NotReady until the leader hears 4 matched its commit index,
	// which can trail 4 applying `seen` (the learner's own entry commits after it): retry only that.
	step(std::string(name) + ": incarnation 4 promoted");
	const auto start = steady::now();
	for (int not_ready = 0;; ++not_ready) {
		auto e = c.nodes[leader]->attempt(g, [g, m = promoted(c.membership(leader, g), 4)](Driver<GroupSink> *d) { return changing(d, g, m); }, 10s);
		if (!e)
			return std::printf("%s: 4 promoted after %d NotReady refusals\n", name, not_ready), true;
		int why = -1;
		try {
			std::rethrow_exception(e);
		} catch (const rejected &r) {
			why = int(r.reason);
		} catch (...) {
		}
		if (why != int(RejectReason::NotReady) || ms_since(start) >= 10'000)
			return std::printf("%s: promoting 4 did not commit (reject reason %d, -1 for none; %d NotReady before it)\n", name, why, not_ready), false;
		std::this_thread::sleep_for(10ms);
	}
}

std::uint64_t misplaced(Cluster &c) {
	std::uint64_t sum = 0;
	for (auto &n : c.nodes)
		sum += n ? n->misplaced.load() : 0;
	return sum;
}

// frame_admission's joiner: incarnation 4 on node 4 starts with an empty membership, so nothing
// it knows names its leader; it catches up as a learner over connections the group's voters
// share, is promoted, and commits with the others (async-drivers X1, Y4).
void joiner() {
	const GroupId g = groups_on(2, 1, 1)[0];
	Cluster c("joiner", {g});
	for (NodeId n = 1; n <= 3; ++n)
		c.start(n, 2);
	c.start(4, 2, {});
	step("joiner: the group elects and commits");
	bool ok = commit_everywhere(c.of({1, 2, 3}), g, "a", 60'000);
	const NodeId leader = c.leader({1, 2, 3}, g);
	ok = ok && leader && add_voter_4(c, leader, g, "a", "joiner");
	step("joiner: the four commit");
	ok = ok && commit_everywhere(c.of({1, 2, 3, 4}), g, "b", 60'000);
	auto s = c.nodes[4]->state(g);
	const bool votes = s && votes_in(s->membership, 4);
	std::printf("joiner: learner 4 caught up from leader %llu, was promoted and commits with the others: %s (votes %d, committed %llu, members %zu, misplaced %llu)\n",
				(unsigned long long)leader, ok ? "yes" : "NO", int(votes), s ? (unsigned long long)s->committed : 0ull,
				s ? s->membership.members.size() : 0, (unsigned long long)misplaced(c));
	assert(ok && votes && !misplaced(c));
}

// frame_admission's lagging follower: node 3 is cut off while incarnation 4 joins, is promoted
// and takes over by transfer, so 3's membership never names 4; once the cut heals, 3 catches up
// from leader 4.
void lagging() {
	const GroupId g = groups_on(2, 0, 1)[0];
	Cluster c("lagging", {g});
	for (NodeId n = 1; n <= 3; ++n)
		c.start(n, 2);
	c.start(4, 2, {});
	step("lagging: the group elects and commits");
	bool ok = commit_everywhere(c.of({1, 2, 3}), g, "a", 60'000);
	step("lagging: node 3 is cut off");
	cut = 3;
	ok = ok && commit_everywhere(c.of({1, 2}), g, "a2", 60'000);
	const NodeId leader = c.leader({1, 2}, g);
	ok = ok && leader && add_voter_4(c, leader, g, "a2", "lagging");
	step("lagging: leadership moves to 4");
	ok = ok && c.nodes[leader]->call(g, [g](Driver<GroupSink> *d) { return transferring(d, g, 4); }, 10s) &&
		 until([&] { return c.leader({1, 2, 4}, g) == 4; }, 10'000);
	const bool unnamed = !find_member(c.membership(3, g), 4);
	const auto lag = c.nodes[3]->state(g)->committed;
	step("lagging: the cut heals");
	cut = 0;
	ok = ok && commit_everywhere(c.of({1, 2, 3, 4}), g, "b", 60'000);
	const NodeId after = c.leader({1, 2, 3, 4}, g);
	auto s = c.nodes[3]->state(g);
	const bool named = votes_in(s->membership, 4);
	std::printf("lagging: node 3 missed 4's addition (4 unnamed in its membership: %d, committed %llu), then caught up from leader %llu: %s (committed %llu, 4 votes in its membership: %d, misplaced %llu)\n",
				int(unnamed), (unsigned long long)lag, (unsigned long long)after, ok ? "yes" : "NO", (unsigned long long)s->committed,
				int(named), (unsigned long long)misplaced(c));
	assert(ok && unnamed && named && !misplaced(c));
}

// A2: node 1 runs 2 loops, then restarts on its journal with 3. The journal re-partitions, the
// transport places each group by the same slot rule, and every group commits on all three with
// node 1 receiving each group's frames on its new loop.
void relayout() {
	std::vector<GroupId> groups, moving;
	for (GroupId g = 1000, staying = 0; moving.size() < 2 || staying < 2; ++g) {
		const auto slot = j::host_detail::slot(g);
		const bool moves = j::host_detail::loop(slot, 2) != j::host_detail::loop(slot, 3);
		if (moves ? moving.size() < 2 : staying < 2) {
			groups.push_back(g);
			moves ? moving.push_back(g) : void(++staying);
		}
	}
	Cluster c("relayout", groups);
	for (NodeId n = 1; n <= 3; ++n)
		c.start(n, 2);
	for (auto g : groups) {
		step("relayout: group " + std::to_string(g) + " commits on 2 loops");
		const bool committed = commit_everywhere(c.of({1, 2, 3}), g, "before", 60'000);
		assert(committed);
	}
	step("relayout: node 1 restarts with 3 loops");
	c.start(1, 3);
	auto &one = *c.nodes[1];
	assert(one.journal->loops() == 3 && one.host.transport->loops() == 3);
	bool ok = true;
	for (auto g : groups) {
		step("relayout: group " + std::to_string(g) + " commits with node 1 on 3 loops");
		const auto k = one.host.transport->loop_of_group(g);
		const bool committed = commit_everywhere(c.of({1, 2, 3}), g, "after", 60'000);
		const auto s = one.state(g);
		std::printf("relayout: group %llu on loop %u of 2, then %u of 3 (journal: %u), %s; committed on all three: %s (node 1 term %llu, committed %llu)\n",
					(unsigned long long)g, j::host_detail::loop(j::host_detail::slot(g), 2), k, one.journal->loop(g),
					std::find(moving.begin(), moving.end(), g) != moving.end() ? "moved" : "stayed", committed ? "yes" : "NO",
					s ? (unsigned long long)s->term : 0ull, s ? (unsigned long long)s->committed : 0ull);
		ok = ok && committed && one.journal->loop(g) == k && s;
	}
	std::uint64_t received = 0;
	for (std::uint32_t k = 0; k != 3; ++k)
		received += one.host.transport->stats(k).received;
	std::printf("relayout: node 1 received %llu frames on 3 loops, %llu off their group's loop\n", (unsigned long long)received,
				(unsigned long long)one.misplaced.load());
	assert(ok && received && !one.misplaced);
}

// The per-frame rule and the group-open exchange over the wire, host 1 sending to host 2. Host
// 2 stores `ok` as host 1 does, four groups each with one open field differing, and `late` not
// yet. Each refusal shows in host 2's counters and in what reached its groups.
void identity() {
	constexpr std::uint32_t L = 2;
	Host one(1, L), two(2, L);
	one.open(addresses({&two}));
	two.open(addresses({&one}));
	const GroupId ok = 1001, cluster = 1002, group = 1003, epoch = 1004, profile = 1005, late = 1006;
	const auto differing = [](void (*change)(GroupOpen &)) {
		auto o = Host::test_open();
		change(o);
		return o;
	};
	one.stores({ok, cluster, group, epoch, profile, late});
	two.stores({ok});
	two.stores({cluster}, differing([](GroupOpen &o) { o.cluster[0] = 'X'; }));
	two.stores({group}, differing([](GroupOpen &o) { o.group[15] = 'X'; }));
	two.stores({epoch}, differing([](GroupOpen &o) { o.epoch[8] = 'X'; }));
	two.stores({profile}, differing([](GroupOpen &o) { o.profile[31] ^= 1; }));
	int zeros = 0;  // a zero cluster, group or epoch is refused at store
	for (auto zero : {+[](GroupOpen &o) { o.cluster = {}; }, +[](GroupOpen &o) { o.group = {}; }, +[](GroupOpen &o) { o.epoch = {}; }})
		try {
			two.stores({late}, differing(zero));
		} catch (const std::invalid_argument &) {
			++zeros;
		}
	std::printf("identity: store refused %d of 3 opens with a zero cluster, group or epoch\n", zeros);
	assert(zeros == 3);
	std::mutex mutex;
	std::map<std::pair<GroupId, std::string>, std::uint64_t> got;  // by group and payload
	for (std::uint32_t k = 0; k != L; ++k)
		two.transport->on_deliver(k, [&](const Received &r) {
			std::lock_guard hold(mutex);
			++got[{r.route.group, r.payload}];
			return true;
		});
	auto received = [&](GroupId g, const std::string &payload) {
		std::lock_guard hold(mutex);
		return got[{g, payload}];
	};
	auto from_group = [&](GroupId g) {
		std::lock_guard hold(mutex);
		std::uint64_t sum = 0;
		for (auto &[key, n] : got)
			sum += key.first == g ? n : 0;
		return sum;
	};
	auto send = [&](GroupId g, NodeId source, NodeId destination, std::string payload) {
		const auto k = one.transport->loop_of_group(g);
		one.post(k, [&one, g, source, destination, k, payload] {
			one.transport->send(k, LinkLane::Control, FrameKind::control, {g, source, destination}, 2, payload);
		});
	};
	auto counters = [&] {
		std::printf("identity: host 2 counts opens %llu, mismatched %llu, unstored %llu, unopened %llu, misrouted %llu, spoofed %llu; host 1 heard closed %llu\n",
					(unsigned long long)total(two, &HostTransportStats::opens), (unsigned long long)total(two, &HostTransportStats::mismatched),
					(unsigned long long)total(two, &HostTransportStats::unstored), (unsigned long long)total(two, &HostTransportStats::unopened),
					(unsigned long long)total(two, &HostTransportStats::misrouted), (unsigned long long)total(two, &HostTransportStats::spoofed),
					(unsigned long long)total(one, &HostTransportStats::closed));
	};
	one.start();
	two.start();
	step("identity: the connection comes up");
	warm([&] { send(ok, 1, 2, "warm"); }, [&] { return received(ok, "warm") > 0; });
	step("identity: 20 rounds of each refusal");
	for (int i = 0; i != 20; ++i) {
		for (auto g : {cluster, group, epoch, profile, late})
			send(g, 1, 2, "x");
		send(ok, 1, 7, "misrouted");  // a destination incarnation host 2 does not hold
		send(ok, 3, 2, "spoofed");    // incarnation 3, which the membership puts on node 3
		send(ok, 9, 2, "unnamed");    // an incarnation the membership does not name: admitted
		std::this_thread::sleep_for(20ms);
	}
	const bool settled = until(
		[&] {
			return total(two, &HostTransportStats::misrouted) == 20 && total(two, &HostTransportStats::spoofed) == 20 &&
				   total(two, &HostTransportStats::unopened) == 80 && received(ok, "unnamed") == 20;
		},
		20'000);
	counters();
	std::printf("identity: delivered of 20 each: cluster %llu, group %llu, epoch %llu, profile %llu, late %llu, misrouted %llu, spoofed %llu, unnamed %llu\n",
				(unsigned long long)from_group(cluster), (unsigned long long)from_group(group), (unsigned long long)from_group(epoch),
				(unsigned long long)from_group(profile), (unsigned long long)from_group(late), (unsigned long long)received(ok, "misrouted"),
				(unsigned long long)received(ok, "spoofed"), (unsigned long long)received(ok, "unnamed"));
	assert(settled);
	for (auto g : {cluster, group, epoch, profile, late})
		assert(from_group(g) == 0);
	assert(!received(ok, "misrouted") && !received(ok, "spoofed"));
	assert(total(two, &HostTransportStats::mismatched) >= 4 && total(two, &HostTransportStats::unstored) >= 20);

	step("identity: host 2 stores the late group; host 1 opens it again");
	two.loops[two.transport->loop_of_group(late)]->at([&] { two.store(late, 2, Host::test_open()); });
	const bool late_opened = until([&] { return send(late, 1, 2, "late"), received(late, "late") > 0; }, 20'000);
	std::printf("identity: once host 2 stored it, the late group's frames arrive: %s\n", late_opened ? "yes" : "NO");
	assert(late_opened);

	step("identity: host 1 stores ok again under another epoch");
	const auto epoch2 = differing([](GroupOpen &o) { o.epoch.fill('Y'); });
	one.loops[one.transport->loop_of_group(ok)]->at([&] { one.store(ok, 1, epoch2); });
	const auto mismatched = total(two, &HostTransportStats::mismatched);
	for (int i = 0; i != 20; ++i) {
		send(ok, 1, 2, "epoch2");
		std::this_thread::sleep_for(20ms);
	}
	const bool reopened = until([&] { return total(two, &HostTransportStats::mismatched) > mismatched; }, 20'000);
	std::this_thread::sleep_for(300ms);
	std::printf("identity: under host 1's new epoch, host 2 refused its open: %s, and delivered %llu of 20\n", reopened ? "yes" : "NO",
				(unsigned long long)received(ok, "epoch2"));
	assert(reopened && !received(ok, "epoch2"));
	step("identity: host 2 stores ok under the same epoch");
	two.loops[two.transport->loop_of_group(ok)]->at([&] { two.store(ok, 2, epoch2); });
	const bool agreed = until([&] { return send(ok, 1, 2, "agreed"), received(ok, "agreed") > 0; }, 20'000);
	std::printf("identity: once both store the new epoch, frames arrive: %s\n", agreed ? "yes" : "NO");
	assert(agreed);
	step("identity: host 2 stores ok again under a third epoch");
	two.loops[two.transport->loop_of_group(ok)]->at([&] { two.store(ok, 2, differing([](GroupOpen &o) { o.epoch.fill('Z'); })); });
	const auto restored = total(two, &HostTransportStats::mismatched);
	for (int i = 0; i != 20; ++i) {
		send(ok, 1, 2, "epoch3");
		std::this_thread::sleep_for(20ms);
	}
	const bool closed_again = until([&] { return total(two, &HostTransportStats::mismatched) > restored; }, 20'000);
	std::this_thread::sleep_for(300ms);
	std::printf("identity: once host 2 stored another epoch, host 1's open no longer holds: refused %s, delivered %llu of 20\n",
				closed_again ? "yes" : "NO", (unsigned long long)received(ok, "epoch3"));
	assert(closed_again && !received(ok, "epoch3"));

	step("identity: host 2 forgets ok");
	two.loops[two.transport->loop_of_group(ok)]->at([&] { two.transport->forget(ok); });
	const auto unstored = total(two, &HostTransportStats::unstored);
	for (int i = 0; i != 20; ++i) {
		send(ok, 1, 2, "forgotten");
		std::this_thread::sleep_for(20ms);
	}
	const bool refused = until([&] { return total(two, &HostTransportStats::unstored) >= unstored + 20; }, 20'000);
	counters();
	std::printf("identity: after host 2 forgot it, the group's frames are refused: %s, delivered %llu of 20\n", refused ? "yes" : "NO",
				(unsigned long long)received(ok, "forgotten"));
	assert(refused && !received(ok, "forgotten"));
	one.stop();
	two.stop();
}

// leftover: frames a read handed over before it failed (an oversized length) leave under their
// own connection, never under the next read's: node 1 never opens g, so g's frame is unopened.
void leftover() {
	Host two(2, 1), three(3, 1);
	two.open(addresses({&three}));
	three.open(addresses({&two}));
	const GroupId g = 1001;
	two.stores({g});
	three.stores({g});
	std::mutex mutex;
	std::map<NodeId, std::uint64_t> by_source;
	std::vector<std::string> seen;
	two.transport->on_deliver(0, [&](const Received &r) {
		std::lock_guard hold(mutex);
		++by_source[r.route.source];
		if (r.route.source == 1)
			seen.push_back("source 1 over node " + std::to_string(r.node) + ": " + r.payload);
		return true;
	});
	auto delivered = [&](NodeId source) {
		std::lock_guard hold(mutex);
		return by_source[source];
	};
	two.start();
	three.start();
	auto honest = [&] {
		three.post(0, [&three, g] { three.transport->send(0, LinkLane::Control, FrameKind::control, {g, 3, 2}, 2, "honest"); });
	};
	step("leftover: host 3 opens g on host 2");
	warm(honest, [&] { return delivered(3) > 0; });

	step("leftover: node 1 connects over raw Links and never opens g");
	LinkOptions options;
	options.connection.maximum_frame = 8 << 20;
	auto attacker = std::make_unique<RawPeer>(1, 2, two.port(), options);
	const bool up = attacker->dial(2);
	std::printf("leftover: node 1's connection to host 2 is up: %s\n", up ? "yes" : "NO");
	assert(up);

	step("leftover: node 1 sends a frame for g, then one over host 2's bound");
	attacker->send(RawPeer::frame(g, 1, 2, "evil"));
	attacker->send(RawPeer::frame(g, 1, 2, std::string(5 << 20, 'B')));
	const bool failed = until([&] { return attacker->ended > 0; }, 10'000);
	std::printf("leftover: host 2 ended node 1's connection: %s\n", failed ? "yes" : "NO");

	step("leftover: host 3 sends 20 frames");
	for (int i = 0; i != 20; ++i) {
		honest();
		std::this_thread::sleep_for(20ms);
	}
	std::this_thread::sleep_for(500ms);
	std::uint64_t unopened = 0, received = 0;
	for (std::uint32_t k = 0; k != two.loops.size(); ++k)
		unopened += two.transport->stats(k).unopened, received += two.transport->stats(k).received;
	{
		std::lock_guard hold(mutex);
		for (auto &s : seen)
			std::printf("leftover: host 2 delivered %s\n", s.c_str());
	}
	const auto bad = delivered(1);
	std::printf("leftover: host 2 received %llu frames, refused %llu unopened; delivered from incarnation 1 (never opened g): %llu; from 3: %llu\n",
				(unsigned long long)received, (unsigned long long)unopened, (unsigned long long)bad, (unsigned long long)delivered(3));
	std::printf("leftover: %s\n", bad ? "node 1's frame was admitted under host 3's open" : "no frame of node 1 admitted");
	attacker.reset();
	assert(failed && !bad && unopened >= 1 && delivered(3) > 0);
}

// reconnect: a peer's open holds on the connection it came on only. Node 1, over raw Links,
// opens g and its frame arrives; on its next connection, g's frame without the open is refused
// as unopened and closed back, and arrives once node 1 opens g there again.
void reconnect() {
	Host two(2, 1);
	two.open({});
	const GroupId g = 1001;
	two.stores({g});
	std::atomic<std::uint64_t> delivered{0};
	two.transport->on_deliver(0, [&](const Received &r) {
		delivered += r.route.source == 1;
		return true;
	});
	two.start();
	const auto open = encode_open(g, Host::test_open());
	const auto &stats = two.transport->stats(0);
	RawPeer one(1, 2, two.port());

	step("reconnect: node 1 opens g and sends a frame");
	const bool up = one.dial(2);
	assert(up);
	one.send(open);
	one.send(RawPeer::frame(g, 1, 2, "first"));
	const bool first = until([&] { return delivered == 1; }, 10'000);
	std::printf("reconnect: on the first connection, g's frame arrives: %s\n", first ? "yes" : "NO");

	step("reconnect: node 1 ends the connection and dials again");
	const bool retired = one.retire(2), again = one.dial(2);
	std::printf("reconnect: the first connection ended: %s; the second is up: %s\n", retired ? "yes" : "NO", again ? "yes" : "NO");
	assert(first && retired && again);

	step("reconnect: node 1 sends g's frame without its open");
	one.send(RawPeer::frame(g, 1, 2, "second"));
	const bool refused = until([&] { return stats.unopened >= 1 && one.closed >= 1; }, 5'000);
	std::this_thread::sleep_for(200ms);
	std::printf("reconnect: refused unopened %llu, closed back %llu, delivered %llu of 2\n", (unsigned long long)stats.unopened.load(),
				(unsigned long long)one.closed.load(), (unsigned long long)delivered.load());
	assert(refused && delivered == 1);

	step("reconnect: node 1 opens g on the second connection");
	one.send(open);
	one.send(RawPeer::frame(g, 1, 2, "third"));
	const bool reopened = until([&] { return delivered == 2; }, 10'000);
	std::printf("reconnect: once opened again, g's frame arrives: %s; opens %llu, mismatched %llu\n", reopened ? "yes" : "NO",
				(unsigned long long)stats.opens.load(), (unsigned long long)stats.mismatched.load());
	assert(reopened && stats.opens == 2 && stats.mismatched == 0 && stats.unopened == 1);
}
