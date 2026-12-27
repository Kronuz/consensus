// Groups cases on lane fetches alongside consensus, and the leader's slow sync
#include "groups_test_support.h"
#include "groups_test_probes.h"
#include "groups_test_cluster.h"

using namespace groups_test_detail;

namespace {
// The longest each loop of each node went without turning while it runs: a 10 ms probe posted to
// every loop, its wait counted until it runs. One loop late while the rest turn is a call that
// blocked that loop; every loop late at once is the host stopping the process. The first loop
// 1.5 s late prints every thread's stack, between two readings of each loop's run state and CPU
// time: a late loop that ran its CPU runs a long handler, one runnable without CPU is a thread the
// host does not run, one in U waits in the kernel.
// The probe LoopLags reads as in U, or -1: FETCH_ALONGSIDE_STALL's stand-in for a kernel wait.
std::atomic<long> forced_u{-1};
struct LoopLags {
	struct Probe {
		std::atomic<std::int64_t> posted{-1};  // ms since `began`, -1 when none waits
		std::atomic<std::uint64_t> worst{0};
		std::atomic<std::uint64_t> kernel{0};  // the longest run of U samples while it waits
	};
	std::vector<Node *> nodes;
	std::uint32_t L;
	std::shared_ptr<std::vector<Probe>> probes;
	std::atomic<bool> done{false};
	bool dumped = false;  // the sampler's own
	Spindump spindump{"loop-lags"};  // a stuck loop in state U: its kernel stacks
	KernelProbe kernel;  // the kernel's network memory and pages since the probe began
	std::vector<std::int64_t> noted;  // per loop, the probe its U-state line was printed for
	std::vector<std::int64_t> in_u;   // per loop, when its current run of U samples began, or -1
	std::thread thread;
	// A loop 250 ms without turning, once it is in U: its thread, user stack, kernel entry and the
	// kernel's counters, and the spindump starts (its kernel stacks while the wait lasts).
	void note(std::size_t i, std::int64_t waited) {
		auto &loop = *nodes[i / L]->host.loops[i % L];
		char state = '?';
		(void)thread_cpu_us(loop.thread, state);
		if (state != 'U')
			return;
		noted[i] = (*probes)[i].posted.load();
		std::uint64_t tid = 0;
#ifdef __APPLE__
		(void)pthread_threadid_np(loop.thread.native_handle(), &tid);
#endif
		const auto stack = loop_stack(loop), entry = kernel_entry(loop);
		spindump.start();
		std::printf("loop-lags: node %llu loop %zu %lld ms without turning, in U (thread 0x%llx):%s;%s%s\n",
					(unsigned long long)nodes[i / L]->host.node, i % L, (long long)waited, (unsigned long long)tid, stack.c_str(),
					entry.c_str(), kernel.sample().c_str());
		std::fflush(stdout);
	}
	LoopLags(std::vector<Node *> of, std::uint32_t loops)
		: nodes(std::move(of)), L(loops), probes(std::make_shared<std::vector<Probe>>(nodes.size() * L)), noted(probes->size(), -1),
		  in_u(probes->size(), -1) {
		thread = std::thread([this] {
			while (!done) {
				for (std::size_t i = 0; i != probes->size(); ++i) {
					auto &p = (*probes)[i];
					const auto now = std::int64_t(ms_since(began));
					if (const auto at = p.posted.load(); at >= 0) {
						p.worst = std::max<std::uint64_t>(p.worst, std::uint64_t(now - at));
						const char run = now - at >= 20 ? state(i) : '?';
						if (run == 'U') {
							if (in_u[i] < 0)
								in_u[i] = now;
							p.kernel = std::max<std::uint64_t>(p.kernel, std::uint64_t(now - in_u[i]));
						} else
							in_u[i] = -1;
						if (now - at >= 250 && noted[i] != at)
							note(i, now - at);
						// A loop in U has its user stack in its U line and its kernel stacks in the
						// spindump; the dump would freeze the process and this count with it.
						if (now - at >= 1'500 && run != 'U' && !std::exchange(dumped, true)) {
							std::printf("node %llu loop %zu has not turned for %lld ms; every thread's stack:\n",
										(unsigned long long)nodes[i / L]->host.node, i % L, (long long)(now - at));
							const auto before = threads();
							if (before[i].second == 'U')
								spindump.start();
							const auto t = steady::now();
							print_stacks();
							const auto after = threads();
							const auto ms = ms_since(t);
							for (std::size_t j = 0; j != probes->size(); ++j)
								std::printf("node %llu loop %zu: %c then %c, %llu ms of CPU in %llu ms\n", (unsigned long long)nodes[j / L]->host.node,
											j % L, before[j].second, after[j].second,
											(unsigned long long)((after[j].first - std::min(after[j].first, before[j].first)) / 1000), (unsigned long long)ms);
						}
						continue;
					}
					in_u[i] = -1;
					p.posted = now;
					nodes[i / L]->host.post(std::uint32_t(i % L), [probes = probes, i] {
						auto &q = (*probes)[i];
						q.worst = std::max<std::uint64_t>(q.worst, ms_since(began) - std::uint64_t(q.posted.load()));
						q.posted = -1;
					});
				}
				std::this_thread::sleep_for(10ms);
			}
		});
	}
	// Each loop's thread: its CPU microseconds and run state.
	std::vector<std::pair<std::uint64_t, char>> threads() const {
		std::vector<std::pair<std::uint64_t, char>> r(probes->size(), {0, '?'});
		for (std::size_t j = 0; j != r.size(); ++j)
			r[j].first = thread_cpu_us(nodes[j / L]->host.loops[j % L]->thread, r[j].second);
		return r;
	}
	std::uint64_t worst(std::size_t node, std::uint32_t loop) const { return (*probes)[node * L + loop].worst; }
	// The longest a node's loop sat in an uninterruptible kernel wait (U) without turning.
	std::uint64_t kernel_wait(std::size_t node, std::uint32_t loop) const { return (*probes)[node * L + loop].kernel; }
	char state(std::size_t i) const {
		if (forced_u.load() == long(i))
			return 'U';
		char r = '?';
		(void)thread_cpu_us(nodes[i / L]->host.loops[i % L]->thread, r);
		return r;
	}
	void stop() {
		if (!done.exchange(true)) {
			thread.join();
			spindump.print();
		}
	}
	~LoopLags() { stop(); }
};
} // namespace

// slow-sync (consensus-inline-sync-loop A1): three nodes of one loop each, so the group's journal
// and every link of a node share its one loop; a follower's next journal operation is held 6 s
// (a runner's slow sync). Its loop keeps turning, so no node loses a peer and the leader keeps its
// term, and commits go on through the leader and the other follower meanwhile.
void slow_sync() {
	const GroupId g = groups_on(1, 0, 1)[0];
	Cluster c("slow-sync", {g});
	for (NodeId n = 1; n <= 3; ++n)
		c.start(n, 1);
	auto all = c.of({1, 2, 3});
	step("slow-sync: the group elects and commits");
	assert(commit_everywhere(all, g, "before", 30'000));
	const NodeId leader = c.leader({1, 2, 3}, g);
	assert(leader);
	const Term term = c.nodes[leader]->state(g)->term;
	const NodeId slow = leader == 1 ? 2 : 1, other = 6 - leader - slow;
	auto gone = [&] {
		std::uint64_t sum = 0;
		for (auto *n : all)
			sum += n->host.transport->stats(0).gone;
		return sum;
	};
	const auto gone_before = gone();
	step("slow-sync: node " + std::to_string(slow) + "'s next journal operation takes 6 s; commits go on");
	Lag lag;
	LoopLags lags(all, 1);
	c.nodes[slow]->per[0]->io.delay = 6'000;
	const auto start = steady::now();
	unsigned commits = 0;
	bool quorum = true;  // each command on the leader and the other follower within 2 s
	std::uint64_t slowest = 0;
	while (ms_since(start) < 7'000) {
		const auto begun = steady::now();
		const auto command = "during " + std::to_string(++commits);
		const bool ok = commit_everywhere(c.of({NodeId(leader), NodeId(other)}), g, command, 2'000);
		quorum &= ok;
		slowest = std::max(slowest, ms_since(begun));
		std::this_thread::sleep_for(100ms);
	}
	step("slow-sync: every node catches up");
	const bool caught_up = commit_everywhere(all, g, "after", 30'000);
	lags.stop();
	const auto lagged = lag.stop();
	const auto held = c.nodes[slow]->per[0]->io.longest.load();
	auto s = c.nodes[leader]->state(g);
	const bool kept = s && s->role == Role::Leader && s->term == term;
	const auto lost = gone() - gone_before;
	std::uint64_t turned = 0;
	for (std::size_t n = 0; n != all.size(); ++n)
		turned = std::max(turned, lags.worst(n, 0));
	const auto bound = 1'000 + lagged;
	const bool ok = held >= 6'000 && lost == 0 && kept && quorum && caught_up && turned < bound;
	std::printf("slow-sync: node %llu's journal operation held %llu ms; its loop and every node's turned within %llu ms (%llu allowed: "
				"1,000 plus the host's %llu ms of lag); peers lost %llu; node %llu %s term %llu; %u commits on the leader and node %llu "
				"within 2 s each: %s (slowest %llu ms); all three caught up: %s; %s\n",
				(unsigned long long)slow, (unsigned long long)held, (unsigned long long)turned, (unsigned long long)bound,
				(unsigned long long)lagged, (unsigned long long)lost, (unsigned long long)leader, kept ? "keeps" : "LOST", (unsigned long long)term,
				commits, (unsigned long long)other, quorum ? "yes" : "NO", (unsigned long long)slowest, caught_up ? "yes" : "NO",
				ok ? "ok" : "FAILED");
	assert(ok);
}

// fetch-alongside-consensus (D102, Peers' F2 on the lane's fetch): three nodes of 4 loops, a
// group's Drivers over the transport; rounds of four 8 MiB fetches (method 1), both ways between
// nodes, through 1 MiB lane budgets, while a command commits every 50 ms. Every fetch arrives
// exact, every commit lands on all three within 2 s, and the leader keeps its term. The group
// shares its loop with links that serve fetches, as a host places them by default: on nodes 2
// and 3 it sits with the link to node 1, which serves node 1's fetches. Its journal syncs off the
// loop (the native completion), so a runner's slow sync holds the Driver, never the links. Each round's
// replies are built before its fetches go out and the readers move them out, so no connection's
// loop builds 8 MiB: a host serves from memory (docs/mechanisms/peer-fetch.md). The 2 s allows
// what the host took: the longest journal operation, process stall and uninterruptible kernel
// wait of a loop that carries the group (a runner short of network memory sleeps a non-blocking
// send in its mbuf allocator). The term allows a stall or such a wait past the 1,000 ms
// election timeout, or the leader's own journal operation past it: a Core whose persistence is
// out does not drive (ARCHITECTURE.md, Core), so that leader sends nothing until its sync
// completes. A follower's slow sync keeps the term.
// FETCH_ALONGSIDE_SLOW_SYNC=ms makes one follower's next sync that slow;
// FETCH_ALONGSIDE_SLOW_READ=ms makes building each of node 2's first two replies (round 1's)
// that slow. fetch-alongside-leader-sync makes the leader's next sync 6 s slow.
std::string pattern(std::size_t n, unsigned seed) {
	std::string s(n, '\0');
	for (std::size_t i = 0; i != n; ++i)
		s[i] = char((i * 2654435761u + seed * 40503u) >> 13);
	return s;
}
void fetch_alongside(std::uint64_t leader_sync = 0) {
	constexpr std::size_t size = 8 << 20, budget = 1 << 20;
	// The group on the loop of the Control links to node 1; the fetches run on the bulk loop.
	constexpr std::uint32_t L = 4;
	const std::uint32_t group_loop = j::host_detail::loop(j::host_detail::slot(1), L);
	const GroupId g = groups_on(L, group_loop, 1)[0];
	std::uint64_t slow_read = 0;
	std::atomic<int> slow_replies{0};
	if (const char *ms = std::getenv("FETCH_ALONGSIDE_SLOW_READ")) {
		slow_read = std::strtoull(ms, nullptr, 10);
		slow_replies = 2;
		std::printf("fetch-alongside: building each of node 2's first two replies takes %s ms longer\n", ms);
	}
	// Node n's reply.
	auto reply = [&](NodeId n) {
		auto bytes = pattern(size, unsigned(n));
		if (n == 2 && slow_read && slow_replies.fetch_sub(1) > 0)
			std::this_thread::sleep_for(std::chrono::milliseconds(slow_read));
		return bytes;
	};
	// Each node's replies built for the round; a fetch asked again past them builds its own on
	// the loop, counted.
	struct Replies {
		std::mutex mutex;
		std::vector<std::string> ready;
		std::atomic<std::uint64_t> on_loop{0};
	};
	std::array<Replies, 4> replies;
	Cluster c(leader_sync ? "fetch-alongside-leader-sync" : "fetch-alongside", {g});  // a journal directory each: ctest runs both at once
	c.options_of = [&reply, &replies](NodeId n) {
		HostTransportOptions o;
		o.rpc.outgoing_bytes = o.rpc.calling_bytes = budget;
		o.rpc.serving_bytes = 8 * size;  // the replies a node serves at once: `fetches` (4) for each of two peers
		o.rpc.fetch_bytes = 2 * size;
		o.rpc.reader = bytes_reader([n, &reply, &replies](std::string_view name) -> std::optional<std::string> {
			if (name != "history/table")
				return std::nullopt;
			auto &r = replies[n];
			{
				std::lock_guard hold(r.mutex);
				if (!r.ready.empty()) {
					auto bytes = std::move(r.ready.back());
					r.ready.pop_back();
					return bytes;
				}
			}
			++r.on_loop;
			return reply(n);
		});
		return o;
	};
	for (NodeId n = 1; n <= 3; ++n)
		c.start(n, L);
	for (NodeId n = 2; n <= 3; ++n)
		assert(c.nodes[n]->host.transport->loop_of_node(1) == c.nodes[n]->host.transport->loop_of_group(g) && "the group shares node 1's Control link's loop");
	auto all = c.of({1, 2, 3});
	step("fetch-alongside: the group elects and commits");
	assert(commit_everywhere(all, g, "before", 30'000));
	const NodeId leader = c.leader({1, 2, 3}, g);
	assert(leader);
	const Term term = c.nodes[leader]->state(g)->term;

	struct Fetched {
		std::atomic<bool> done{false};
		std::error_code error;
		std::optional<std::string> bytes;
		std::uint64_t ended = 0;  // ms into the rounds
	};
	steady::time_point start;
	auto fetch = [&](NodeId from, NodeId peer) {
		auto got = std::make_shared<Fetched>();
		auto &h = c.nodes[from]->host;
		h.loops[h.transport->bulk_loop_of_node(peer)]->at([&] {
			h.transport->fetch(peer, "history/table", [got, &start](std::error_code e, std::optional<std::string> b) {
				got->error = e;
				got->bytes = std::move(b);
				got->ended = ms_since(start);
				got->done = true;
			});
			return 0;
		});
		return got;
	};
	std::uint64_t quiet = 0;
	for (int i = 0; i != 4; ++i) {
		for (auto *n : all)
			for (auto &p : n->per)
				p->io.longest = 0;
		Stalls stalls;
		LoopLags lags(all, L);
		const auto begun = steady::now();
		const auto command = "quiet " + std::to_string(i);
		const bool ok = commit_everywhere(all, g, command, 2'000);
		const auto took = ms_since(begun);
		const auto stalled = stalls.stop();
		lags.stop();
		quiet = std::max(quiet, took);
		if (!ok) {
			std::printf("fetch-alongside: command %s not on all three within 2,000 ms (%llu ms); the host stalled this process at most %llu ms\n",
						command.c_str(), (unsigned long long)took, (unsigned long long)stalled);
			for (NodeId n = 1; n <= 3; ++n) {
				auto *node = c.nodes[n].get();
				std::string turned, longest;  // per loop, "a/b/c/d"
				for (std::uint32_t k = 0; k != L; ++k) {
					turned += (k ? "/" : "") + std::to_string(lags.worst(n - 1, k));
					longest += (k ? "/" : "") + std::to_string(node->per[k]->io.longest.load());
				}
				auto s = node->state(g);
				std::printf("fetch-alongside: node %llu has it: %s; %s in term %llu, committed %llu, applied %llu, last %llu; its loops "
							"went at most %s ms without turning, their longest journal operations took %s ms\n",
							(unsigned long long)n, node->has(g, command) ? "yes" : "NO",
							!s ? "no state" : s->role == Role::Leader ? "leader" : "not leader", (unsigned long long)(s ? s->term : 0),
							(unsigned long long)(s ? s->committed : 0), (unsigned long long)(s ? s->applied : 0),
							(unsigned long long)(s ? s->last : 0), turned.c_str(), longest.c_str());
			}
		}
		assert(ok);
		std::this_thread::sleep_for(50ms);
	}
	const std::vector<std::pair<NodeId, NodeId>> pairs{{1, 2}, {1, 3}, {3, 2}, {2, 3}};
	constexpr unsigned rounds = 4;
	unsigned round = 0, exact = 0, commits = 0;
	std::uint64_t slowest = 0;
	bool committed = true;
	std::vector<std::shared_ptr<Fetched>> fetches;
	std::vector<std::string> misses;  // each inexact fetch, each commit past 2 s, the first term change
	// Each inexact fetch: its error, or its first byte that differs from the pattern.
	auto check = [&](const Fetched &f, std::pair<NodeId, NodeId> pair) {
		const auto want = pattern(size, unsigned(pair.second));
		if (!f.error && f.bytes && *f.bytes == want)
			return true;
		std::string what = f.error ? "error " + f.error.message() : !f.bytes ? std::string("nullopt") : "";
		if (what.empty()) {
			const auto &got = *f.bytes;
			std::size_t at = 0;
			while (at != std::min(got.size(), want.size()) && got[at] == want[at])
				++at;
			char text[160];
			std::snprintf(text, sizeof text, "%zu bytes of %zu, first differing byte %zu (got %d, want %d)", got.size(), want.size(), at,
						  at < got.size() ? int(static_cast<unsigned char>(got[at])) : -1, int(static_cast<unsigned char>(want[at])));
			what = text;
		}
		misses.push_back("round " + std::to_string(round) + ": node " + std::to_string(pair.first) + "'s fetch from node " +
						 std::to_string(pair.second) + " ended at " + std::to_string(f.ended) + " ms: " + what);
		return false;
	};
	for (auto *n : all)
		for (auto &p : n->per)
			p->io.longest = 0;
	// FETCH_ALONGSIDE_SLOW_SYNC=ms: a follower's next journal operation takes that much longer.
	if (const char *ms = std::getenv("FETCH_ALONGSIDE_SLOW_SYNC")) {
		const NodeId slow = leader == 2 ? 3 : 2;
		c.nodes[slow]->per[c.nodes[slow]->host.transport->loop_of_group(g)]->io.delay = std::strtoull(ms, nullptr, 10);
		std::printf("fetch-alongside: node %llu's next journal operation takes %s ms longer\n", (unsigned long long)slow, ms);
	}
	if (leader_sync) {
		c.nodes[leader]->per[group_loop]->io.delay = leader_sync;
		std::printf("fetch-alongside: node %llu's (the leader's) next sync takes %llu ms longer\n", (unsigned long long)leader,
					(unsigned long long)leader_sync);
	}
	// The loops that carry the group: each node's group loop and the links between the leader
	// and its followers. Only their kernel waits are the host's for the commit bound and the term.
	auto carries = [&](NodeId n, std::uint32_t k) {
		auto &t = *c.nodes[n]->host.transport;
		if (k == group_loop)
			return true;
		if (n != leader)
			return k == t.loop_of_node(leader);
		return k == t.loop_of_node(leader == 1 ? 2 : 1) || k == t.loop_of_node(leader == 3 ? 2 : 3);
	};
	// FETCH_ALONGSIDE_STALL=kind:ms blocks loops at round 2 for ms, LoopLags reading one as in a
	// kernel wait (U): kernel, the leader's group loop in U; follower-kernel, a follower's; user,
	// the leader's group loop in user space while a loop that carries no group is in U.
	std::string stall_kind;
	std::uint64_t stall_ms = 0;
	if (const char *v = std::getenv("FETCH_ALONGSIDE_STALL"); v && std::strchr(v, ':')) {
		stall_kind.assign(v, std::strchr(v, ':'));
		stall_ms = std::strtoull(std::strchr(v, ':') + 1, nullptr, 10);
	}
	auto stall = [&] {
		const NodeId at = stall_kind == "follower-kernel" ? (leader == 2 ? 3 : 2) : leader;
		std::uint32_t k = group_loop;
		if (stall_kind == "user") {
			c.nodes[at]->host.post(group_loop, [stall_ms] { std::this_thread::sleep_for(std::chrono::milliseconds(stall_ms)); });
			k = 0;
			while (k != L && carries(at, k))
				++k;
			assert(k != L && "a loop without the group");
		} else
			assert((stall_kind == "kernel" || stall_kind == "follower-kernel") && "FETCH_ALONGSIDE_STALL=kernel|follower-kernel|user:ms");
		const long probe = long((at - 1) * L + k);
		c.nodes[at]->host.post(k, [probe, stall_ms] {
			forced_u = probe;
			std::this_thread::sleep_for(std::chrono::milliseconds(stall_ms));
			forced_u = -1;
		});
		std::printf("fetch-alongside: node %llu's loop %u reads as in a kernel wait for %llu ms (%s)\n", (unsigned long long)at, k,
					(unsigned long long)stall_ms, stall_kind.c_str());
	};
	Stalls stalls;
	LoopLags lags(all, L);
	bool changed = false;
	step("fetch-alongside: " + std::to_string(rounds) + " rounds of four 8 MiB fetches beside commits");
	start = steady::now();
	while (ms_since(start) < 60'000) {
		if (std::all_of(fetches.begin(), fetches.end(), [](auto &f) { return f->done.load(); })) {
			for (std::size_t i = 0; i != fetches.size(); ++i)
				exact += check(*fetches[i], pairs[i]);
			fetches.clear();
			if (round == rounds)
				break;
			++round;
			if (stall_ms && round == 2)
				stall();
			for (auto [from, peer] : pairs) {
				auto bytes = reply(peer);
				std::lock_guard hold(replies[peer].mutex);
				replies[peer].ready.push_back(std::move(bytes));
			}
			for (auto [from, peer] : pairs)
				fetches.push_back(fetch(from, peer));
		}
		const auto begun = ms_since(start);
		const bool ok = commit_everywhere(all, g, "command " + std::to_string(++commits), 30'000);
		const auto took = ms_since(start) - begun;
		committed &= ok;
		slowest = std::max(slowest, took);
		if (!ok || took > 2'000)
			misses.push_back("command " + std::to_string(commits) + " began at " + std::to_string(begun) + " ms: " +
							 (ok ? "on all three in " + std::to_string(took) + " ms" : "not on all three within 30 s"));
		if (auto s = c.nodes[leader]->state(g); !changed && !(s && s->role == Role::Leader && s->term == term)) {
			changed = true;
			misses.push_back("node " + std::to_string(leader) + " no longer leads term " + std::to_string(term) + " at " +
							 std::to_string(ms_since(start)) + " ms");
		}
		std::this_thread::sleep_for(50ms);
	}
	const auto elapsed = ms_since(start);
	const auto stalled = stalls.stop();
	lags.stop();
	std::uint64_t kernel = 0;  // the longest kernel wait of a loop that carries the group
	for (NodeId n = 1; n <= 3; ++n)
		for (std::uint32_t k = 0; k != L; ++k)
			if (carries(n, k))
				kernel = std::max(kernel, lags.kernel_wait(n - 1, k));
	auto s = c.nodes[leader]->state(g);
	const bool kept = s && s->role == Role::Leader && s->term == term;
	std::uint64_t held = 0;
	for (auto *n : all)
		for (auto &p : n->per)
			held = std::max<std::uint64_t>(held, p->io.longest);
	const auto host = held + stalled + kernel, bound = 2'000 + host;
	const auto led = c.nodes[leader]->per[group_loop]->io.longest.load();  // the leader's own longest journal operation
	const bool timely = committed && slowest < bound, leads = kept || stalled >= 1'000 || kernel >= 1'000 || led >= 1'000;
	for (auto &m : misses)
		std::printf("fetch-alongside: %s\n", m.c_str());
	std::printf("fetch-alongside: links to nodes 1, 2 and 3 on loops %u, %u and %u of %u; the group on loop %u\n",
				j::host_detail::loop(j::host_detail::slot(1), L), j::host_detail::loop(j::host_detail::slot(2), L),
				j::host_detail::loop(j::host_detail::slot(3), L), L, group_loop);
	for (NodeId n = 1; n <= 3; ++n) {
		auto &h = c.nodes[n]->host;
		std::uint64_t gone = 0, links = 0, aborted = 0, timed_out = 0;
		std::string turned, took;  // per group loop, "a/b/c/d"
		for (std::uint32_t k = 0; k != h.loops.size(); ++k) {
			if (k < L) {
				turned += (k ? "/" : "") + std::to_string(lags.worst(n - 1, k));
				took += (k ? "/" : "") + std::to_string(c.nodes[n]->per[k]->io.longest.load());
			}
			gone += h.transport->stats(k).gone;
			links += h.loops[k]->at([&] { return h.transport->link_stats(k).established; });
			aborted += h.transport->lane_stats(k).ended(rpc::Outcome::connection_aborted);
			timed_out += h.transport->lane_stats(k).ended(rpc::Outcome::timed_out);
		}
		auto t = c.nodes[n]->state(g);
		std::printf("fetch-alongside: node %llu: %llu links established, %llu peers gone, calls ended connection_aborted %llu, "
					"timed_out %llu; %s in term %llu; its loops went at most %s ms without turning, their longest journal "
					"operations took %s ms\n",
					(unsigned long long)n, (unsigned long long)links, (unsigned long long)gone, (unsigned long long)aborted,
					(unsigned long long)timed_out, !t ? "no state" : t->role == Role::Leader ? "leader" : "not leader",
					(unsigned long long)(t ? t->term : 0), turned.c_str(), took.c_str());
	}
	std::printf("fetch-alongside: the host stalled this process at most %llu ms (a stack dump, not counted: %llu ms); replies built on a loop (asked again): %llu\n",
				(unsigned long long)stalled, (unsigned long long)dump_stall.load(), (unsigned long long)(replies[1].on_loop + replies[2].on_loop + replies[3].on_loop));
	std::printf("fetch-alongside: %u rounds of %zu x 8 MiB fetched through 1 MiB lane budgets in %llu ms, %u of %u exact; %u commits "
				"beside them, each on all three within %llu ms (2,000 plus the host's %llu: a journal operation's %llu, a stall's %llu, a "
				"loop's kernel wait %llu): %s "
				"(slowest %llu ms; 4 quiet ones before, slowest %llu ms); node %llu leads in term %llu throughout "
				"(its own longest journal operation %llu ms): %s\n",
				round, pairs.size(), (unsigned long long)elapsed, exact, rounds * unsigned(pairs.size()), commits, (unsigned long long)bound,
				(unsigned long long)host, (unsigned long long)held, (unsigned long long)stalled, (unsigned long long)kernel, timely ? "yes" : "NO",
				(unsigned long long)slowest,
				(unsigned long long)quiet, (unsigned long long)leader, (unsigned long long)term, (unsigned long long)led,
				kept ? "yes" : leads ? "no, allowed: the host or its own journal operation held it past the election timeout" : "NO");
	assert(round == rounds && exact == rounds * pairs.size() && timely && leads);
}
