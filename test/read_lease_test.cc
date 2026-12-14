/*
 * Copyright (c) 2026 Germán Méndez Bravo (Kronuz)
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
 * THE SOFTWARE.
 */

// Read leases (docs/mechanisms/read-lease.md): one case per lifecycle transition, each checking
// the lease's values. The cluster cases run Cores whose clocks keep their own rates, and after
// every event an oracle fails any lease held once a later-term leader exists, and any lease whose
// state misses a write acknowledged before its anchor (at a leader, before the lookup).
// test/read_lease_mutants.py seeds a fault per case; the plain test fails at each.
//   usage: read_lease_test [case]
#include "consensus/core.h"

#include <cstdio>
#include <cstdlib>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <vector>

using namespace kronuz::consensus;

namespace {

// Detent's fixed-voter profile with leases: E 1,000 ms, heartbeat 100 ms, a 1% drift bound.
constexpr Timing lease_timing{100, 500, 1000, 2000, 60000, false, 10000};
constexpr std::uint64_t E = 1000, d = 2;
constexpr std::uint64_t l_L = 978;  // (E - d)(1 - rho) / (1 + rho), rounded down
constexpr double rho = 0.01;

int failures = 0;
void check(bool value, std::string_view what) {
	if (!value) { ++failures; std::printf("FAIL %.*s\n", int(what.size()), what.data()); }
}

FixedConfiguration config(NodeId local, std::size_t voters) {
	FixedConfiguration c; c.cluster[0] = 'L'; c.configuration[0] = 'R'; c.local = local;
	for (NodeId id = 1; id <= voters; ++id) { c.voters.push_back(id); }
	return c;
}
template <class M> const M* find(const Actions& actions) {
	for (const auto& a : actions) {
		if (auto s = std::get_if<Send>(&a)) { if (auto m = std::get_if<M>(&s->message)) { return m; } }
	}
	return nullptr;
}
template <class M> const M* find(Actions&&) = delete;  // a pointer into a temporary dangles
template <class M> std::size_t sends(const Actions& actions) {
	std::size_t n = 0;
	for (const auto& a : actions) { if (auto s = std::get_if<Send>(&a)) { n += std::holds_alternative<M>(s->message); } }
	return n;
}

// One Core driven by hand, its storage completed at once: the follower cases.
struct Solo {
	std::unique_ptr<Core> core;
	Actions last;
	explicit Solo(NodeId local = 1, std::size_t voters = 3, RecoveredState state = {}, Timing timing = lease_timing) {
		state.configuration = config(local, voters);
		core = std::make_unique<Core>(config(local, voters), std::move(state), Limits{}, timing);
	}
	Actions& step(Event event) {
		last = core->step(std::move(event));
		for (std::size_t i = 0; i < last.size(); ++i) {
			if (auto p = std::get_if<Persist>(&last[i])) {
				auto more = core->step(Persisted{p->token});
				for (auto& a : more) { last.push_back(std::move(a)); }
			}
		}
		return last;
	}
	Actions& receive(NodeId from, Message message, std::uint64_t at) { return step(Receive{from, std::move(message), {}, at}); }
	// An append from `leader` in `term` with `rpc` and a grant, as its start `start` sends it.
	Actions& append(NodeId leader, Term term, Token rpc, std::uint64_t at, LeaseGrant grant = {}, Token start = 22) {
		return receive(leader, AppendRequest{term, rpc, 0, 0, 0, 0, {}, 0, start, grant}, at);
	}
};

// A follower that answered rpc 1 of leader 2's start 22 at 100, in term 1.
Solo answered() {
	Solo s;
	s.step(Tick{0, 1500}); s.step(Start{11});
	auto& out = s.append(2, 1, 1, 100);
	auto* r = find<AppendResponse>(out);
	check(r && r->rpc == 1 && r->start == 22 && r->success, "the follower answers the append with its rpc and start");
	return s;
}

// Follower: a grant counts only from its current leader in its term, echoing an answer of that
// leader's start in its ring, with something left; it ends at its answer plus what is left, less d.
void grants() {
	{
		auto s = answered();
		s.append(2, 1, 2, 150, LeaseGrant{7, 900, 0});
		check(s.core->lease_until(0) == 0, "a grant echoing no answer of the follower's adds nothing");
		s.append(2, 1, 3, 160, LeaseGrant{1, 0, 0});
		check(s.core->lease_until(0) == 0, "a grant with nothing left adds nothing");
		s.append(2, 1, 4, 170, LeaseGrant{1, 900, 0});
		check(s.core->lease_until(0) == 100 + 900 - d, "the lease ends at the echoed answer's time plus what is left, less d");
		s.append(2, 1, 5, 180, LeaseGrant{4, 950, 0}, 23);
		check(s.core->lease_until(0) == 100 + 900 - d, "a grant naming another start's rpc adds nothing");
		s.append(2, 1, 6, 190, LeaseGrant{5, 950, 0}, 22);
		check(s.core->lease_until(0) == 100 + 900 - d, "an rpc answered under another start does not match this start's");
	}
	{
		// A duplicate append answered again, its answer landing in a lower slot of the wrapped
		// ring: the lease still runs from the first answer, which the leader may have counted.
		Solo s;
		s.step(Tick{0, 1500}); s.step(Start{11});
		for (Token rpc = 1; rpc <= 16; ++rpc) { s.append(2, 1, rpc, 100 + rpc); }
		s.append(2, 1, 16, 400);
		s.append(2, 1, 17, 410, LeaseGrant{16, 900, 0});
		check(s.core->lease_until(0) == 116 + 900 - d, "a duplicate's later answer anchors nothing: " + std::to_string(s.core->lease_until(0)));
	}
	{
		auto s = answered();
		s.append(3, 1, 2, 150, LeaseGrant{1, 900, 0});
		check(s.core->leader() == 3 && s.core->lease_until(0) == 0, "a grant from another leader of the term adds nothing");
	}
	{
		auto s = answered();
		s.append(2, 2, 2, 150, LeaseGrant{1, 900, 0});
		check(s.core->term() == 2 && s.core->lease_until(0) == 0, "a grant from a later term adds nothing");
	}
	{
		auto s = answered();
		s.append(2, 1, 2, 120, LeaseGrant{1, 900, 0});
		s.append(3, 2, 5, 150);
		s.append(2, 1, 3, 160, LeaseGrant{1, 900, 0});
		check(s.core->term() == 2 && s.core->leader() == 3 && s.core->lease_until(0) == 0, "a grant from an earlier term adds nothing");
	}
}

// Follower: its entries drop with its term, leader or role, on Gone and LeaderGone; those two keep
// the vote guard, which still refuses a pre-vote.
void drops() {
	auto leased = [] {
		auto s = answered();
		s.append(2, 1, 2, 120, LeaseGrant{1, 900, 0});
		check(s.core->lease_until(0) == 998, "the follower holds its lease");
		return s;
	};
	{
		auto s = leased();
		s.append(2, 2, 3, 130);
		check(s.core->lease_until(0) == 0, "a later term drops it");
	}
	{
		auto s = leased();
		s.append(3, 1, 3, 130);
		check(s.core->lease_until(0) == 0, "another leader drops it");
	}
	{
		auto s = leased();
		s.receive(2, TimeoutNow{1, 0, 9}, 130);
		check(s.core->role() == Role::Candidate && s.core->lease_until(0) == 0, "campaigning drops it");
	}
	{
		auto s = leased();
		s.receive(2, Gone{1}, 130);
		check(s.core->leader() == 0 && s.core->lease_until(0) == 0, "its leader's Gone drops it");
		auto* r = find<PreVoteResponse>(s.receive(3, PreVoteRequest{2, 0, 0}, 1110));
		check(r && !r->granted, "Gone keeps the vote guard: a pre-vote within E of the leader's frame is refused");
		r = find<PreVoteResponse>(s.receive(3, PreVoteRequest{2, 0, 0}, 1121));
		check(r && r->granted, "the guard opens E after the leader's last frame");
	}
	{
		auto s = leased();
		s.step(LeaderGone{2});
		check(s.core->leader() == 0 && s.core->lease_until(0) == 0, "LeaderGone drops it");
		auto* r = find<PreVoteResponse>(s.receive(3, PreVoteRequest{2, 0, 0}, 1110));
		check(r && !r->granted, "LeaderGone keeps the vote guard");
	}
}

// Follower: an entry another dominates (index at or below, end at or after) drops; every other
// stays and answers lookups at its index, so a follower whose apply trails answers from it.
void staircase() {
	Solo s;
	s.step(Tick{0, 1500}); s.step(Start{11});
	s.append(2, 1, 1, 100); s.append(2, 1, 2, 200); s.append(2, 1, 3, 300);
	s.append(2, 1, 4, 310, LeaseGrant{1, 900, 5});
	s.append(2, 1, 5, 320, LeaseGrant{2, 900, 8});
	check(s.core->lease_until(4) == 0, "no entry covers below its index");
	check(s.core->lease_until(5) == 998 && s.core->lease_until(7) == 998, "the older entry still answers below the newer's index");
	check(s.core->lease_until(8) == 1098 && s.core->lease_until(100) == 1098, "the newer entry answers at and above its index");
	s.append(2, 1, 6, 330, LeaseGrant{1, 950, 9});
	check(s.core->lease_until(9) == 1098, "a dominated grant adds nothing");
	s.step(Tick{998, 1500});
	check(s.core->lease_until(6) == 0 && s.core->lease_until(8) == 1098, "an entry ends at its own end");
	s.append(2, 1, 7, 999, LeaseGrant{3, 900, 4});
	check(s.core->lease_until(4) == 1198 && s.core->lease_until(9) == 1198, "an entry at a lower index ending later dominates the others");
	s.append(2, 1, 8, 1000, LeaseGrant{7, 150, 2});
	check(s.core->lease_until(2) == 1147 && s.core->lease_until(3) == 1147, "an entry below another, ending before it, answers below the other's index");
	check(s.core->lease_until(4) == 1198 && s.core->lease_until(9) == 1198, "and the later-ending entry above it stays");
}

// The clocks the oracle and the cases use: each host's clock is offset + rate x real time.
struct Host {
	NodeId id;
	double rate = 1, offset = 0;
	Token nonce;
	std::uint64_t delay;  // its election delay
	std::unique_ptr<Core> core;
	HardState hard; std::vector<Entry> log;  // its durable state
	bool hold_disk = false;
	std::optional<Persist> pending;
	std::vector<std::pair<NodeId, Message>> retained;  // frames waiting for the persist, with their receipt
	std::vector<std::uint64_t> received;
};
struct Frame { double at; std::uint64_t seq; NodeId from, to; Message message; std::uint64_t sent; };

// Cores over a network with a latency per frame and a clock rate per host. Frames step at their
// receiver's clock (Receive::at); a host ticks at its next deadline, as a Driver's wheel does.
struct Cluster {
	double now = 0, latency = 5;
	std::map<NodeId, Host> hosts;
	std::vector<Frame> wire, sent;
	std::uint64_t seq = 0;
	std::set<NodeId> isolated;
	std::set<std::pair<NodeId, NodeId>> cut;
	// As a Worker does: a frame reaching a busy Core has its lease part stepped (Core::lease_step)
	// and, unless that was all of it, waits for the persist; off, a busy Core drops it.
	bool retain = false;
	std::function<bool(const Frame&)> lose;
	std::function<void(const Frame&)> delivered;  // after each delivery
	std::function<void()> stepped;  // after each step
	const bool trace = std::getenv("READ_LEASE_TRACE") != nullptr;
	std::map<Term, double> elected;  // when a leader of each term first led
	std::vector<std::pair<double, Index>> acked;  // writes a leader acknowledged, in time order
	std::set<Index> acked_indices;
	RequestId request = 100;
	std::size_t count;

	explicit Cluster(std::size_t n, Timing timing = lease_timing) : count(n) {
		for (NodeId id = 1; id <= n; ++id) {
			auto& h = hosts[id];
			h.id = id; h.nonce = 1000 + id; h.delay = E + 300 * (id - 1);
			RecoveredState state; state.configuration = config(id, n);
			h.core = std::make_unique<Core>(config(id, n), std::move(state), Limits{}, timing);
		}
	}
	Host& host(NodeId id) { return hosts.at(id); }
	Core& core(NodeId id) { return *host(id).core; }
	double local(const Host& h) const { return h.offset + h.rate * now; }
	std::uint64_t clock(const Host& h) const { return std::uint64_t(local(h)); }
	std::uint64_t clock(NodeId id) { return clock(host(id)); }
	double real(const Host& h, std::uint64_t at) const { return (double(at) - h.offset) / h.rate; }

	void start() {
		for (auto& [id, h] : hosts) { step(id, Tick{clock(h), h.delay}); step(id, Start{h.nonce}); }
	}
	void step(NodeId id, Event event) {
		auto& h = host(id);
		const auto kind = event.index();
		consume(id, h.core->step(std::move(event)));
		if (trace) { std::fprintf(stderr, "%9.2f node %llu event %zu: %s\n", now, (unsigned long long)id, kind, state(id).c_str()); }
		observe();
		if (stepped) { stepped(); }
	}
	// A host's state for a failure line or the trace.
	std::string state(NodeId id) {
		auto& h = host(id); auto& c = *h.core;
		return "clock " + std::to_string(clock(h)) + " role " + std::to_string(int(c.role())) + " term " + std::to_string(c.term()) + " leader " + std::to_string(c.leader()) +
			" transferring " + std::to_string(c.transferring()) + " commit " + std::to_string(c.committed()) + " last " + std::to_string(c.last_index()) +
			" lease " + std::to_string(c.lease_until(c.applied()));
	}
	void complete_disk(NodeId id) {
		auto& h = host(id);
		auto p = std::move(*h.pending); h.pending.reset();
		if (p.batch.hard) { h.hard = *p.batch.hard; }
		if (p.batch.log) {
			h.log.resize(std::size_t(p.batch.log->replace_from - 1));
			for (const auto& e : p.batch.log->entries) { h.log.push_back(e); }
		}
		step(id, Persisted{p.token});
		// The frames that waited, in order, while nothing persists.
		while (!h.retained.empty() && !h.core->busy()) {
			auto [from, message] = std::move(h.retained.front()); const auto at = h.received.front();
			h.retained.erase(h.retained.begin()); h.received.erase(h.received.begin());
			deliver(id, from, std::move(message), at);
		}
	}
	// A frame to `id` received at its clock `at`: stepped, or, at a busy Core with `retain`, its
	// lease part stepped and the rest kept for the persist.
	void deliver(NodeId id, NodeId from, Message message, std::uint64_t at) {
		auto& h = host(id);
		if (!retain || !h.core->busy()) { step(id, Receive{from, std::move(message), {}, at}); return; }
		auto lease = h.core->lease_step(Receive{from, message, {}, at}, true);
		consume(id, std::move(lease.actions));
		observe();
		if (!lease.done) { h.retained.emplace_back(from, std::move(message)); h.received.push_back(at); }
	}
	void consume(NodeId id, Actions actions) {
		auto& h = host(id);
		for (auto& a : actions) {
			if (auto p = std::get_if<Persist>(&a)) {
				check(!h.pending, "one disk batch outstanding");
				h.pending = std::move(*p);
				if (!h.hold_disk) { complete_disk(id); }
			} else if (auto s = std::get_if<Send>(&a)) {
				Frame f{now + latency, seq++, id, s->peer, s->message, clock(h)};
				sent.push_back(f); wire.push_back(std::move(f));
			} else if (auto c = std::get_if<Committed>(&a)) {
				// A leader acknowledges its term's writes once applied.
				for (const auto& e : c->entries) {
					if (e.kind == EntryKind::Command && h.core->role() == Role::Leader && acked_indices.insert(e.index).second) { acked.emplace_back(now, e.index); }
				}
				step(id, Applied{c->entries.back().index});
			} else if (auto f = std::get_if<Fenced>(&a)) {
				check(false, "a replica fenced: " + f->reason);
			}
		}
	}
	// The oracle, after every step: no lease is held once a later-term leader exists, and a held
	// lease's state holds every write acknowledged (E - d) / (1 + rho) before its end, and at a
	// leader, every write acknowledged before the lookup.
	void observe() {
		for (auto& [id, h] : hosts) {
			if (h.core->role() == Role::Leader) { elected.emplace(h.core->term(), now); }
		}
		for (auto& [id, h] : hosts) {
			const auto applied = h.core->applied();
			const auto until = h.core->lease_until(applied);
			if (!until || double(until) <= local(h)) { continue; }
			for (const auto& [term, at] : elected) {
				if (term > h.core->term() && at <= now) {
					check(false, "node " + std::to_string(id) + " holds a lease of term " + std::to_string(h.core->term()) + " after term " + std::to_string(term) + "'s election");
				}
			}
			const double end = now + (double(until) - local(h)) / h.rate, anchor = end - double(E - d) / (1 + rho);
			const bool leading = h.core->role() == Role::Leader;
			for (const auto& [at, index] : acked) {
				if ((at <= anchor || (leading && at <= now)) && index > applied) {
					check(false, "node " + std::to_string(id) + " answers at " + std::to_string(applied) + " without write " + std::to_string(index));
				}
			}
		}
	}
	bool blocked(const Frame& f) const {
		return isolated.contains(f.from) || isolated.contains(f.to) || cut.contains({f.from, f.to}) || (lose && lose(f));
	}
	// Runs every frame and deadline due through `until`, in time order.
	void run_until(double until) {
		std::map<NodeId, std::uint64_t> ticked;  // the clock of each host's last Tick
		for (std::size_t guard = 0; guard < 2000000; ++guard) {
			std::size_t frame = wire.size(); NodeId tick = 0;
			for (std::size_t i = 0; i < wire.size(); ++i) {
				if (frame == wire.size() || std::pair{wire[i].at, wire[i].seq} < std::pair{wire[frame].at, wire[frame].seq}) { frame = i; }
			}
			double next = frame < wire.size() ? wire[frame].at : until + 1;
			for (auto& [id, h] : hosts) {
				auto due = h.core->next_deadline();
				if (due == std::numeric_limits<std::uint64_t>::max()) { continue; }
				if (auto it = ticked.find(id); it != ticked.end() && due <= it->second) { due = it->second + 1; }  // due again once its clock moves
				const double at = std::max(now, real(h, due));
				if (at < next) { next = at; tick = id; }
			}
			if (next > until) { now = until; return; }
			now = std::max(now, next);
			if (tick) {
				auto& h = host(tick); ticked[tick] = clock(h);
				step(tick, Tick{clock(h), h.delay});
				continue;
			}
			auto f = std::move(wire[frame]); wire.erase(wire.begin() + std::ptrdiff_t(frame));
			if (blocked(f)) { continue; }
			deliver(f.to, f.from, f.message, clock(host(f.to)));
			if (delivered) { delivered(f); }
		}
		check(false, "the run ends within its bound");
	}
	void propose(NodeId leader, std::string command = "w") { step(leader, Propose{++request, std::move(command)}); }
	NodeId leader() const {
		NodeId found = 0; Term term = 0;
		for (const auto& [id, h] : hosts) { if (h.core->role() == Role::Leader && h.core->term() >= term) { found = id; term = h.core->term(); } }
		return found;
	}
	std::uint64_t lease(NodeId id) { return core(id).lease_until(core(id).applied()); }
	bool leased(NodeId id) { return double(lease(id)) > local(host(id)); }
};

// Three voters, 1 elected and writing: the common start.
Cluster three(Timing timing = lease_timing) {
	Cluster c(3, timing);
	c.start();
	c.run_until(1500);
	check(c.leader() == 1, "node 1 is elected");
	c.propose(1); c.run_until(c.now + 300);
	check(c.leased(1) && c.leased(2) && c.leased(3), "every member holds a lease in steady state");
	return c;
}

// Leader: one whose commit trails an entry its predecessor acknowledged grants nothing below
// its term's first entry, and holds no lease until an append sent after that entry committed is
// answered (L1).
void trailing() {
	auto c = three();
	c.propose(1, "acked");
	const Index acked = c.core(1).last_index();
	// 2 holds the write but never learns it committed: 1's frames telling it so are lost.
	c.lose = [&](const Frame& f) { auto a = std::get_if<AppendRequest>(&f.message); return f.from == 1 && f.to == 2 && a && a->commit >= acked; };
	c.run_until(c.now + 50);
	check(c.acked_indices.contains(acked) && c.core(2).last_index() >= acked && c.core(2).committed() < acked, "1 acknowledged a write 2 holds uncommitted");
	c.isolated.insert(1);
	c.hosts.at(3).delay = 1900;  // 2 campaigns first, once 3's guard opens
	Term term = 0; Index first = 0;
	c.delivered = [&](const Frame&) {
		if (!term && c.core(2).role() == Role::Leader) { term = c.core(2).term(); first = c.core(2).last_index(); }
	};
	c.run_until(c.now + 4000);
	check(term && c.leader() == 2, "2 is elected with its commit below the acknowledged write");
	bool granted = false;
	for (const auto& f : c.sent) {
		auto a = std::get_if<AppendRequest>(&f.message);
		if (f.from != 2 || !a || a->term != term || !a->lease.remaining) { continue; }
		granted = true;
		check(a->lease.index >= first, "2 grants nothing below its term's first entry");
	}
	check(granted && c.leased(2) && c.leased(3), "2 leads with a lease and grants one");
}

// Leader: a lone voter is leased once its commit answers reads: at once with its NoOp deferred,
// else once its NoOp commits (R1).
void lone() {
	{
		Solo s(1, 1);
		s.step(Tick{50, 1500}); s.step(Start{11});
		s.step(Tick{60, 1500});
		check(s.core->role() == Role::Leader && s.core->noop_deferred(), "a fresh lone voter leads with its NoOp deferred");
		check(s.core->lease_until(0) == 60 + l_L, "it is leased at once, from its own clock");
	}
	{
		RecoveredState state;
		state.hard = HardState{1, 1, 0};
		state.entries = {{1, 1, EntryKind::Command, "a"}, {2, 1, EntryKind::Command, "b"}};
		Solo s(1, 1, state);
		s.step(Tick{50, 1500}); s.step(Start{11});
		// Restarted with a prior term, its ballot waits out its start guard: Start + E by its clock.
		s.step(Tick{60, 1500}); s.step(Tick{1049, 1500});
		check(s.core->role() == Role::Follower && s.core->term() == 1, "a restarted lone voter does not campaign inside its start guard");
		auto out = s.core->step(Tick{1050, 1500});  // its ballot persists by hand
		std::optional<Token> pending;
		for (std::size_t round = 0; round < 8; ++round) {
			for (auto& a : out) { if (auto p = std::get_if<Persist>(&a)) { pending = p->token; } }
			if (s.core->role() == Role::Leader && !s.core->noop_deferred() && s.core->committed() < 3) {
				check(s.core->lease_until(2) == 0 && s.core->lease_until(3) == 0, "a lone voter elected with its commit below its last holds no lease before its NoOp commits");
			}
			if (!pending) { break; }
			auto token = *pending; pending.reset();
			out = s.core->step(Persisted{token});
		}
		check(s.core->role() == Role::Leader && s.core->committed() == 3, "its NoOp commits");
		check(s.core->lease_until(2) == 0 && s.core->lease_until(3) == 1050 + l_L, "then it is leased over state from its NoOp");
	}
}

// The newest anchor the leader granted with, from its grants on the wire: s = sent + remaining - l_L.
std::uint64_t granted_anchor(const Cluster& c, NodeId leader, Term term) {
	std::uint64_t s = 0;
	for (const auto& f : c.sent) {
		auto a = std::get_if<AppendRequest>(&f.message);
		if (f.from == leader && a && a->term == term && a->lease.remaining) { s = std::max(s, f.sent + a->lease.remaining - l_L); }
	}
	return s;
}

// Leader: a transfer is Void from its start; one that aborts before any TimeoutNow left leads
// on, leased again within l_L and a heartbeat; one whose TimeoutNow left steps it down (L3),
// and the TimeoutNow left only once its clock passed E - d after the newest anchor granted (R3).
void abort_transfer() {
	{
		auto c = three();
		c.isolated.insert(3);
		c.propose(1); c.run_until(c.now + 50);  // 3 falls behind: no TimeoutNow goes
		c.step(1, Tick{c.clock(1), c.host(1).delay});  // the transfer's end counts from here
		c.step(1, TransferLeadership{++c.request, 3});
		check(c.core(1).transferring() && c.lease(1) == 0, "a transfer voids the leader's lease");
		const double began = c.now;
		c.run_until(began + 1990);
		check(c.core(1).transferring() && c.lease(1) == 0, "the lease stays void through the transfer");
		c.run_until(began + 2001);
		check(!c.core(1).transferring() && c.core(1).role() == Role::Leader, "the transfer aborts and 1 leads on: " + c.state(1));
		c.run_until(began + 2000 + 100 + 2 * c.latency + 1);
		check(c.leased(1) && c.leased(2), "reads resume within a heartbeat and a round trip of the abort");
	}
	{
		auto c = three();
		c.lose = [](const Frame& f) { return std::holds_alternative<TimeoutNow>(f.message); };
		const auto term = c.core(1).term();
		c.step(1, Tick{c.clock(1), c.host(1).delay});
		c.step(1, TransferLeadership{++c.request, 3});
		const double began = c.now;
		c.run_until(began + 1990);
		const Frame* first = nullptr;
		for (const auto& f : c.sent) { if (f.from == 1 && std::holds_alternative<TimeoutNow>(f.message)) { first = &f; break; } }
		check(first && first->sent >= granted_anchor(c, 1, term) + E - d, "the TimeoutNow leaves only once 1's clock passed E - d after its newest granted anchor");
		check(c.core(1).role() == Role::Leader && c.lease(1) == 0, "1 leads, void, while its TimeoutNow is out");
		c.run_until(began + 2001);
		check(c.core(1).role() == Role::Follower && c.lease(1) == 0, "an abort after a TimeoutNow left steps the leader down: " + c.state(1));
	}
	{
		// A heartbeat of 900 puts the TimeoutNow's wait, E - d past the anchor a heartbeat back,
		// before the next heartbeat. A frame stamped past the wait, and no Tick, leaves it due.
		constexpr Timing slow{900, 500, 1000, 2000, 60000, false, 10000};
		Cluster c(3, slow);
		c.start(); c.run_until(1500);
		check(c.leader() == 1, "node 1 is elected: " + c.state(1));
		c.propose(1); c.run_until(c.now + 2000);
		const auto beat = c.core(1).next_deadline();
		c.run_until(c.real(c.host(1), beat));  // 1 heartbeats at `beat`; nothing more is delivered
		std::size_t beats = 0;
		for (const auto& f : c.sent) { beats += f.from == 1 && f.sent == beat && std::holds_alternative<AppendRequest>(f.message); }
		check(c.core(1).role() == Role::Leader && beats == 2, "1 heartbeats both followers at its deadline " + std::to_string(beat) + ": " + c.state(1));
		const std::size_t before = c.sent.size();
		c.step(1, TransferLeadership{++c.request, 2});
		const auto wait = c.core(1).next_deadline();
		check(c.core(1).transferring() && c.sent.size() == before && wait > beat && wait < beat + 500,
			"the TimeoutNow waits until " + std::to_string(wait) + ", before the heartbeats' rpc timeout at " + std::to_string(beat + 500));
		c.step(1, Receive{3, PreVoteRequest{c.core(1).term() + 1, 0, 0}, {}, wait + 10});
		check(c.core(1).next_deadline() == wait, "a deadline a frame's time passed is due at once: " + std::to_string(c.core(1).next_deadline()));
		c.step(1, Tick{wait + 10, c.host(1).delay});
		std::size_t left = 0;
		for (std::size_t k = before; k < c.sent.size(); ++k) { left += c.sent[k].from == 1 && std::holds_alternative<TimeoutNow>(c.sent[k].message); }
		check(left == 1, "the Tick it asks for sends the TimeoutNow");
	}
}

// Leader: a transfer asked before the term's NoOp commits, its target cut off, aborted: no lease
// until an append sent after the NoOp committed is answered (R2).
void unconfirmed_transfer() {
	Cluster c(3);
	c.start();
	// 1 is elected with 2's vote; its NoOp reaches 2 only late in the transfer, through a resend
	// (one each rpc_timeout), then 2's answers are lost until the transfer aborts. 3 is cut off.
	c.isolated.insert(3);
	bool late = true;
	std::uint64_t committed_at = 0;
	c.lose = [&](const Frame& f) {
		if (f.from == 1 && f.to == 2 && std::holds_alternative<AppendRequest>(f.message)) { return late; }
		return f.from == 2 && f.to == 1 && committed_at != 0;
	};
	c.stepped = [&] {
		if (!committed_at && c.core(1).role() == Role::Leader && c.core(1).committed() == c.core(1).last_index()) { committed_at = c.clock(1); }
	};
	c.run_until(1100);
	check(c.leader() == 1 && c.core(1).committed() < c.core(1).last_index(), "1 leads with its NoOp uncommitted");
	c.step(1, TransferLeadership{++c.request, 3});
	const double began = c.now;
	c.run_until(began + 1405);
	late = false;
	c.run_until(began + 1500);
	check(committed_at && c.core(1).transferring(), "the NoOp commits during the transfer, before 1's CheckQuorum");
	c.run_until(began + 2001);
	check(!c.core(1).transferring() && c.core(1).role() == Role::Leader, "the transfer aborts with no TimeoutNow out");
	check(c.lease(1) == 0, "no lease from the appends sent before the NoOp committed");
	c.lose = nullptr;
	c.run_until(c.now + 100 + 2 * c.latency + 1);
	check(c.leased(1), "a lease once an append sent after the commit is answered");
	c.run_until(c.now + 100);  // its next heartbeat grants it
	std::uint64_t anchor = 0;
	for (const auto& f : c.sent) {
		auto a = std::get_if<AppendRequest>(&f.message);
		if (f.from == 1 && a && a->lease.remaining) { anchor = f.sent + a->lease.remaining - l_L; break; }
	}
	check(anchor && anchor >= committed_at, "the first lease anchors at an append sent after the commit: anchor " + std::to_string(anchor) + ", commit at " + std::to_string(committed_at));
}

// Guard: a restarted voter refuses pre-votes and untransferred votes for E after its Start; a
// frame steps at its receipt, not at a stale Tick; a Tick earlier than a frame stepped since still
// heartbeats; a leader that leaves leadership refuses votes for E after.
void guards() {
	{
		Solo s;
		s.step(Tick{5000, 1500}); s.step(Start{11});
		auto* r = find<PreVoteResponse>(s.receive(3, PreVoteRequest{1, 0, 0}, 5999));
		check(r && !r->granted, "the start guard refuses a pre-vote within E of the Start");
		check(sends<VoteResponse>(s.receive(3, VoteRequest{1, 0, 0}, 5999)) == 0, "and ignores an untransferred vote");
		r = find<PreVoteResponse>(s.receive(3, PreVoteRequest{1, 0, 0}, 6000));
		check(r && r->granted, "the start guard opens E after the Start");
	}
	{
		Solo s;
		s.step(Tick{100, 1500}); s.step(Start{11});
		s.append(2, 1, 1, 400);
		s.append(2, 1, 2, 410, LeaseGrant{1, 900, 0});
		check(s.core->lease_until(0) == 400 + 900 - d, "the answer is stamped at the frame's receipt, past the stale Tick");
		s.step(Tick{1390, 1500});
		auto* r = find<PreVoteResponse>(s.receive(3, PreVoteRequest{2, 0, 0}, 0));
		check(r && !r->granted, "the guard runs from the frame's receipt, not the stale Tick");
	}
	{
		Cluster c(3);
		c.start(); c.run_until(1500);
		check(c.leader() == 1, "node 1 is elected");
		// A pass reads its Tick, then admits a frame stamped later, then ticks at the earlier time.
		// Its heartbeat is due by 1600; the frame is stamped past it, the Tick before it.
		c.wire.clear();
		c.step(1, Receive{3, PreVoteRequest{c.core(1).term() + 1, 0, 0}, {}, 1650});
		auto out = c.core(1).step(Tick{1500, c.host(1).delay});
		check(sends<AppendRequest>(out) == 2, "a Tick earlier than a frame stepped since still heartbeats");
	}
	{
		Cluster c(3);
		c.start(); c.run_until(1500);
		const auto term = c.core(1).term();
		c.isolated.insert(2); c.isolated.insert(3);
		c.run_until(c.now + 2200);
		check(c.core(1).role() == Role::Follower && c.core(1).term() == term, "CheckQuorum steps the cut-off leader down");
		const auto out = c.core(1).step(Receive{3, PreVoteRequest{term + 1, 100, term}, {}, c.clock(1) + 10});
		auto* r = find<PreVoteResponse>(out);
		check(r && !r->granted, "a leader that left leadership refuses pre-votes for E after");
	}
}

// Leader: s_q counts only voters of the membership in force; a leader removing itself counts
// itself no more (L2).
void membership() {
	auto c = three();
	c.isolated.insert(3);
	c.run_until(c.now + 1500);  // 3's anchor at 1 runs out; 1 and 2 keep a quorum of three
	check(c.core(1).role() == Role::Leader && c.leased(1), "1 keeps its lease with 2");
	Membership next = c.core(1).membership();
	std::erase_if(next.members, [](const Member& m) { return m.incarnation == 1; });
	c.step(1, ChangeMembership{++c.request, next});
	check(!votes_in(c.core(1).membership(), 1), "1 removes itself: the membership in force omits it");
	check(c.lease(1) == 0, "the lease needs a quorum of the new membership, without 1");
	c.run_until(c.now + 300);
	check(c.lease(1) == 0, "2 alone is no quorum of {2, 3}");
}

// Leader: an answer counts only with its append's full identity, (start, rpc): a token alone,
// from another start, credits nothing (L4).
void identity() {
	auto c = three();
	c.isolated.insert(2); c.isolated.insert(3);
	c.run_until(c.now + l_L + 50);
	check(c.core(1).role() == Role::Leader && c.lease(1) == 0, "a leader cut off from both followers loses its lease");
	// Answers 1's next append to 2, as it leaves, naming `start`.
	auto answer = [&](Token start) {
		const std::size_t from = c.sent.size();
		for (int i = 0; i < 700; ++i) {
			c.run_until(c.now + 1);
			for (std::size_t k = from; k < c.sent.size(); ++k) {
				auto a = std::get_if<AppendRequest>(&c.sent[k].message);
				if (c.sent[k].from != 1 || c.sent[k].to != 2 || !a) { continue; }
				const auto through = a->previous + a->entries.size();
				c.step(1, Receive{2, AppendResponse{a->term, a->rpc, true, through, through + 1, a->read_probe, std::nullopt, start}, {}, c.clock(1)});
				return true;
			}
		}
		return false;
	};
	check(answer(c.host(1).nonce + 1) && c.lease(1) == 0, "an answer naming another start credits nothing");
	check(answer(c.host(1).nonce) && c.leased(1), "an answer naming this start credits its append");
}

// R3 under drift: the leader's clock 1% fast, a follower's 1% slow, the TimeoutNow and the
// transferred votes at once: the transferred election follows the follower's lease's end.
void transfer_wait() {
	Cluster c(3);
	c.latency = 0.25;
	c.hosts.at(1).rate = 1.01; c.hosts.at(2).rate = 0.99;
	c.hosts.at(1).delay = 1100;  // 1 campaigns once the others' start guards opened: at real 1089
	c.start(); c.run_until(1500);
	check(c.leader() == 1, "node 1 is elected: " + c.state(1));
	c.propose(1); c.run_until(c.now + 300);
	// A write right after 2's answer arrives grants 2 a lease anchored a round trip back.
	bool armed = true;
	c.delivered = [&](const Frame& f) {
		if (armed && f.from == 2 && f.to == 1 && std::holds_alternative<AppendResponse>(f.message)) {
			armed = false;
			c.propose(1);
			c.step(1, TransferLeadership{++c.request, 3});
		}
	};
	// 2 hears no vote request: 1's own vote elects 3 while 2's lease runs.
	c.lose = [](const Frame& f) { return f.to == 2 && std::holds_alternative<VoteRequest>(f.message); };
	c.run_until(c.now + 2500);
	check(!armed && c.leader() == 3, "the transfer elects 3: " + c.state(3));
}

// Vote guard: a restarted lone voter's own ballot waits out its start guard. 1 removes itself
// from {1, 2}; 2 restarts once its log holds the removal, before its answer reaches 1, so 1's
// lease still rests on 2's earlier answer: 2 leads term 2 only after that lease ended.
void lone_restart() {
	Cluster c(2);
	c.start(); c.run_until(1500);
	check(c.leader() == 1, "node 1 is elected: " + c.state(1));
	c.propose(1); c.run_until(c.now + 300);
	check(c.leased(1) && c.leased(2), "both members hold a lease");
	Membership next = c.core(1).membership();
	std::erase_if(next.members, [](const Member& m) { return m.incarnation == 1; });
	c.step(1, ChangeMembership{++c.request, next});
	const Index removal = c.core(1).last_index();
	std::uint64_t restarted = 0;
	double held = 0;  // the real end of 1's lease at 2's restart
	c.delivered = [&](const Frame& f) {
		if (restarted || f.to != 2 || c.core(2).last_index() < removal) { return; }
		held = c.real(c.host(1), c.lease(1));
		std::erase_if(c.wire, [](const Frame& w) { return w.from == 2; });
		auto& h = c.host(2);
		RecoveredState state; state.configuration = config(2, 2); state.hard = h.hard; state.entries = h.log;
		h.core = std::make_unique<Core>(config(2, 2), std::move(state), Limits{}, lease_timing);
		h.pending.reset();
		restarted = c.clock(h);
		c.step(2, Tick{restarted, h.delay});
		c.step(2, Start{h.nonce + 100});
	};
	c.run_until(c.now + 20);
	c.delivered = nullptr;
	check(restarted && held > c.now, "2 restarted while 1 holds its lease: " + c.state(1));
	c.run_until(c.now + 3000);
	const auto later = c.elected.upper_bound(1);  // the first election after term 1
	check(c.leader() == 2 && later != c.elected.end(), "2 leads a later term: " + c.state(2));
	check(later != c.elected.end() && later->second >= held, "the first later election follows the end of 1's lease at " + std::to_string(held) + ": " + std::to_string(later != c.elected.end() ? later->second : 0.0));
	c.propose(2, "after"); c.run_until(c.now + 5);
	check(c.core(2).committed() == c.core(2).last_index(), "and writes: " + c.state(2));
}

// lease_drift 0 changes nothing: Receive::at moves no clock, so a frame stamped later than the
// next Tick neither drops that Tick nor hides a deadline from next_deadline().
void at_zero() {
	const Timing plain{100, 500, 1000, 2000, 60000, false, 0};
	std::size_t heartbeats[2] = {0, 0};
	std::uint64_t deadlines[2] = {0, 0};
	for (int stamped = 0; stamped < 2; ++stamped) {
		Cluster c(3, plain);
		c.start(); c.run_until(1500);
		check(c.leader() == 1, "node 1 is elected: " + c.state(1));
		// Every frame in flight is answered at 1500, so no flight holds back the heartbeat due at 1650.
		for (std::size_t guard = 0; !c.wire.empty() && guard < 64; ++guard) {
			auto f = std::move(c.wire.front()); c.wire.erase(c.wire.begin());
			c.step(f.to, Receive{f.from, f.message, {}, c.clock(f.to)});
		}
		check(c.wire.empty(), "the wire drains");
		c.step(1, Receive{3, PreVoteRequest{c.core(1).term() + 1, 0, 0}, {}, stamped ? std::uint64_t(1700) : 0});
		auto out = c.core(1).step(Tick{1650, c.host(1).delay});
		heartbeats[stamped] = sends<AppendRequest>(out);
		deadlines[stamped] = c.core(1).next_deadline();
	}
	check(deadlines[0] == 1750 && deadlines[1] == deadlines[0], "the next heartbeat is due at 1750, the frame stamped or not: " + std::to_string(deadlines[0]) + " and " + std::to_string(deadlines[1]));
	check(heartbeats[0] == 2 && heartbeats[1] == 2, "the Tick at 1650 heartbeats both followers, the frame stamped or not: " + std::to_string(heartbeats[0]) + " and " + std::to_string(heartbeats[1]));
}

} // namespace

// The lease step (read-lease.md): a follower whose batch persists answers its leader's appends at
// once for its durable log only, takes their grants then, and answers each rpc once (A2).
void overlap() {
	Solo s;
	s.step(Tick{0, 1500}); s.step(Start{11});
	s.append(2, 1, 1, 50);  // term 1 is durable
	auto& core = *s.core;
	const std::vector<Entry> written{{1, 1, EntryKind::Command, "a"}, {2, 1, EntryKind::Command, "b"}, {3, 1, EntryKind::Command, "c"}};
	auto out = core.step(Receive{2, AppendRequest{1, 2, 0, 0, 0, 0, written, 0, 22, {}}, {}, 100});
	const Persist* persist = nullptr;
	for (const auto& a : out) { if (auto p = std::get_if<Persist>(&a)) { persist = p; } }
	check(persist && core.busy(), "the entries persist");
	auto* r = find<AppendResponse>(out);
	check(r && r->rpc == 2 && r->success && r->matched == 0 && sends<AppendResponse>(out) == 1,
		"its answer goes at once for the durable log only: matched " + std::to_string(r ? r->matched : 99));
	const Token token = persist ? persist->token : 0;
	// A heartbeat through 3 with a grant echoing rpc 2, while the batch persists.
	const Receive beat{2, AppendRequest{1, 3, 3, 1, 3, 0, {}, 0, 22, LeaseGrant{2, 900, 0}}, {}, 150};
	auto step = core.lease_step(beat, true);
	r = find<AppendResponse>(step.actions);
	check(r && r->rpc == 3 && r->success && r->matched == 0 && sends<AppendResponse>(step.actions) == 1,
		"the heartbeat is answered at once, acknowledging the durable 0, not the stepped 3: " + std::to_string(r ? r->matched : 99));
	check(!step.done, "the heartbeat still has a commit and an answer for its step");
	check(core.lease_until(0) == 100 + 900 - d, "its grant is taken at once, at rpc 2's answer: " + std::to_string(core.lease_until(0)));
	auto again = core.lease_step(beat, true);
	check(sends<AppendResponse>(again.actions) == 0 && !again.done && core.lease_until(0) == 100 + 900 - d, "stepping it again answers nothing and changes nothing");
	const Receive keepalive{2, AppendRequest{1, 4, 0, 0, 0, 0, {}, 0, 22, LeaseGrant{3, 950, 0}}, {}, 160};
	auto kept = core.lease_step(keepalive, true);
	r = find<AppendResponse>(kept.actions);
	check(kept.done && r && r->rpc == 4 && r->success && r->matched == 0, "a keepalive is answered and done");
	check(core.lease_until(0) == 150 + 950 - d, "its grant runs from the heartbeat's answer at 150: " + std::to_string(core.lease_until(0)));
	auto persisted = core.step(Persisted{token});
	r = find<AppendResponse>(persisted);
	check(r && r->rpc == 2 && r->matched == 3 && !core.busy(), "the persist sends rpc 2's whole answer");
	Receive full = beat; full.at = 400;
	auto stepped = core.step(std::move(full));
	r = find<AppendResponse>(stepped);
	check(r && r->rpc == 3 && r->matched == 3 && sends<AppendResponse>(stepped) == 1, "the heartbeat's step answers it whole, once, at once");
	check(core.committed() == 0 && core.busy(), "and persists its commit");
}

// Follower (F3): in steady state its last append carried a commit and data_matched, and its batch
// persists; a keepalive's lease step is whole, so it is done and its link reads on. Only a witness
// keeps a truncation bound a keepalive (data_matched 0) would lower.
void keepalive() {
	Solo s;
	s.step(Tick{0, 1500}); s.step(Start{11});
	s.append(2, 1, 1, 50);
	auto& core = *s.core;
	const auto entry = [](Index i, const char* p) { return Entry{i, 1, EntryKind::Command, p}; };
	s.receive(2, AppendRequest{1, 2, 0, 0, 0, 0, {entry(1, "a"), entry(2, "b"), entry(3, "c")}, 0, 22, {}}, 100);
	check(!core.busy() && core.last_index() == 3, "1..3 are durable");
	auto out = core.step(Receive{2, AppendRequest{1, 3, 3, 1, 3, 0, {entry(4, "d")}, 3, 22, {}}, {}, 200});
	check(core.busy() && core.witness_bound() == 3, "entry 4 and commit 3 persist; the append reported data_matched 3: " + std::to_string(core.witness_bound()));
	auto kept = core.lease_step(Receive{2, AppendRequest{1, 4, 0, 0, 0, 0, {}, 0, 22, LeaseGrant{3, 900, 0}}, {}, 250}, true);
	auto* r = find<AppendResponse>(kept.actions);
	check(r && r->rpc == 4 && r->success && r->matched == 0 && sends<AppendResponse>(kept.actions) == 1, "the keepalive is answered at once");
	check(kept.done, "and done: nothing of it is left for its step");
	check(core.lease_until(3) == 200 + 900 - d, "its grant is taken, from rpc 3's answer at 200: " + std::to_string(core.lease_until(3)));
	check(core.witness_bound() == 3, "the bound is untouched: " + std::to_string(core.witness_bound()));
}

// Leader: one whose batch persists 1.5 s keeps its lease and its followers': a keepalive every
// heartbeat, each answer credited while it persists.
void overlap_leader() {
	auto c = three();
	c.retain = true;
	c.host(1).hold_disk = true;
	c.propose(1, "held");
	check(c.core(1).busy(), "1's batch persists");
	const std::size_t from = c.sent.size();
	std::uint64_t leader_lapsed = 0, follower_lapsed = 0;
	c.stepped = [&] {
		leader_lapsed += c.core(1).role() == Role::Leader && !c.leased(1);
		follower_lapsed += !c.leased(2) || !c.leased(3);
	};
	c.run_until(c.now + 1500);
	c.stepped = nullptr;
	std::size_t keepalives = 0;
	for (std::size_t k = from; k < c.sent.size(); ++k) {
		auto a = std::get_if<AppendRequest>(&c.sent[k].message);
		keepalives += c.sent[k].from == 1 && a && a->previous == 0 && a->entries.empty() && a->lease.remaining > 0;
	}
	check(c.core(1).busy() && keepalives >= 2 * 14, "1 sends a granting keepalive each heartbeat while it persists: " + std::to_string(keepalives));
	check(leader_lapsed == 0, "1 holds its lease throughout: " + std::to_string(leader_lapsed) + " steps without");
	check(follower_lapsed == 0, "2 and 3 hold theirs: " + std::to_string(follower_lapsed) + " steps without");
	c.host(1).hold_disk = false;  // the batch's commit persists at once
	c.complete_disk(1); c.run_until(c.now + 50);
	check(c.core(1).committed() == c.core(1).last_index() && c.leased(1), "the batch commits once it persists: " + c.state(1));
}

// Leader: an answer that reaches it while it persists is stepped whole but for its sends, so none
// waits for the persist (its link reads on); the drive after the persist sends the next flight
// before the commit the answers allow persists.
void overlap_answer() {
	auto c = three();
	c.retain = true;
	auto& h = c.host(1);
	h.hold_disk = true;
	c.propose(1, "a");
	const Index a = c.core(1).last_index();
	c.complete_disk(1);  // a is durable and goes to 2 and 3
	c.propose(1, "b");
	const Index b = c.core(1).last_index();
	check(b == a + 1 && c.core(1).busy(), "1 persists b while a is out");
	c.run_until(c.now + 100);
	check(h.retained.empty(), "every answer 1 received while it persists was done: " + std::to_string(h.retained.size()) + " wait");
	check(c.core(1).busy() && c.core(1).committed() < a, "nothing commits while 1 persists: " + c.state(1));
	const std::size_t from = c.sent.size();
	c.complete_disk(1);  // b is durable; a's commit persists, held
	std::set<NodeId> sent_b;
	for (std::size_t k = from; k < c.sent.size(); ++k) {
		auto r = std::get_if<AppendRequest>(&c.sent[k].message);
		if (c.sent[k].from == 1 && r && !r->entries.empty() && r->entries.back().index == b) { sent_b.insert(c.sent[k].to); }
	}
	check(sent_b == std::set<NodeId>{2, 3} && c.core(1).busy(), "b goes to 2 and 3 as a's commit persists: " + std::to_string(sent_b.size()) + " sent, " + c.state(1));
	h.hold_disk = false;
	c.complete_disk(1); c.run_until(c.now + 300);
	check(c.core(1).committed() == b && c.core(2).committed() == b && c.core(3).committed() == b, "a and b commit everywhere: " + c.state(1) + " / " + c.state(2));
}

// The crash model (A3): 2's disk holds its batch while 3 is cut off; 2's answers acknowledge only
// what it made durable, so 1 commits nothing on them. 2 crashes and restarts from its disk: every
// acknowledged write is on a durable quorum, its guard runs from its Start, and the group writes.
void overlap_crash() {
	auto c = three();
	c.retain = true;
	const Index acked = c.core(1).committed();
	c.isolated.insert(3);
	c.host(2).hold_disk = true;
	for (int i = 0; i < 5; ++i) { c.propose(1, "w" + std::to_string(i)); c.run_until(c.now + 40); }
	check(c.host(2).pending && c.core(2).last_index() > c.host(2).log.size(), "2 holds entries it has not made durable: " + c.state(2));
	check(c.core(1).committed() == acked, "1 commits nothing on 2's answers: " + std::to_string(c.core(1).committed()) + " after " + std::to_string(acked));
	for (const auto& f : c.sent) {
		auto r = std::get_if<AppendResponse>(&f.message);
		if (f.from == 2 && r && r->success && r->matched > c.host(2).log.size()) {
			check(false, "2 acknowledged " + std::to_string(r->matched) + " with " + std::to_string(c.host(2).log.size()) + " durable"); break;
		}
	}
	check(c.leased(1), "1 is leased on 2's answers");
	// 2 crashes: its pending batch is lost.
	auto& h = c.host(2);
	std::erase_if(c.wire, [](const Frame& w) { return w.from == 2 || w.to == 2; });
	RecoveredState state; state.configuration = config(2, 3); state.hard = h.hard; state.entries = h.log;
	h.core = std::make_unique<Core>(config(2, 3), std::move(state), Limits{}, lease_timing);
	h.pending.reset(); h.hold_disk = false; h.retained.clear(); h.received.clear();
	const auto restarted = c.clock(h);
	c.step(2, Tick{restarted, h.delay}); c.step(2, Start{h.nonce + 100});
	check(c.lease(2) == 0, "2 restarts unleased");
	// 500 ms on, unheard by any leader: only its start guard refuses. A frame's time is its host's
	// clock, never ahead of it.
	c.isolated.insert(2); c.run_until(c.now + 500); c.isolated.erase(2);
	const auto prevote = c.core(2).step(Receive{3, PreVoteRequest{c.core(2).term() + 1, 100, c.core(2).term()}, {}, c.clock(h)});
	check(c.clock(h) == restarted + 500, "2's clock is 500 ms past its restart: " + std::to_string(c.clock(h) - restarted));
	auto* r = find<PreVoteResponse>(prevote);
	check(r && !r->granted, "2 refuses a pre-vote within E of its restart");
	for (const auto& [at, index] : c.acked) {
		std::size_t holders = 0;  // durable copies, 1's own the reference
		for (auto& [id, host] : c.hosts) { holders += host.log.size() >= index && c.host(1).log.size() >= index && host.log[index - 1] == c.host(1).log[index - 1]; }
		check(holders >= 2, "write " + std::to_string(index) + " is durable on a quorum: " + std::to_string(holders));
	}
	c.isolated.clear();
	c.run_until(c.now + 2000);
	check(c.leader() == 1 && c.core(1).committed() == c.core(1).last_index() && c.core(2).last_index() == c.core(1).last_index(), "the group writes on: " + c.state(1) + " / " + c.state(2));
}

int main(int argc, char** argv) {
	const std::string only = argc > 1 ? argv[1] : "";
	const std::pair<const char*, std::function<void()>> cases[] = {
		{"grants", grants}, {"drops", drops}, {"staircase", staircase}, {"trailing", trailing}, {"lone", lone},
		{"abort", abort_transfer}, {"unconfirmed", unconfirmed_transfer}, {"guards", guards}, {"membership", membership},
		{"identity", identity}, {"transfer-wait", transfer_wait}, {"lone-restart", lone_restart}, {"at-zero", at_zero},
		{"overlap", overlap}, {"keepalive", keepalive}, {"overlap-leader", overlap_leader}, {"overlap-crash", overlap_crash},
		{"overlap-answer", overlap_answer},
	};
	bool ran = false;
	for (const auto& [name, run] : cases) {
		if (!only.empty() && only != "all" && only != name) { continue; }
		ran = true;
		const int before = failures;
		run();
		std::printf("%s: %s\n", name, failures == before ? "ok" : "FAILED");
	}
	if (!ran) { std::printf("no case %s\n", only.c_str()); return 2; }
	std::printf("read_lease: %s\n", failures ? "FAILED" : "ok");
	return failures ? 1 : 0;
}
