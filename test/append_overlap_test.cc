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

// Read leases under steady writes on a slow disk (docs/mechanisms/read-lease.md, "The lease step"):
// three Workers with leases on faultfs, every storage operation held a persist latency drawn from
// [min, max] ms, a write proposed at the leader every 20 ms, frames delivered after 1 ms and admitted
// one per link at a time as Peers::admit does (a refused frame holds its link). Simulated time in
// 1 ms passes, deterministic. Checks by value over the writing phase:
//   - every append without entries (a heartbeat or keepalive) a follower receives is answered in
//     the pass it arrives in;
//   - the leader's lease never lapses (lease left at every pass > 0);
//   - a follower's lease left after every grant it steps > 0;
//   - one leader leads throughout, takes writes steadily, and every write it takes commits and
//     applies at every node once the writes stop.
// It prints the answer delays, the leader's and the followers' lease left, the frames a follower
// refused, and the persist count.
//   usage: append_overlap_test [min max]   (ms; default 300 600)
#include "consensus/worker.h"
#include "faultlab/faultfs.h"

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <deque>
#include <limits>
#include <map>
#include <memory>
#include <random>
#include <set>
#include <string>
#include <vector>

using namespace kronuz::consensus;
namespace j = kronuz::journal;
namespace fl = kronuz::faultlab;

namespace {

int failures = 0;
void check(bool value, const std::string& what) {
	if (!value) { ++failures; std::printf("FAIL %s\n", what.c_str()); }
}

// Detent's fixed-voter profile with leases: E 1,000 ms, heartbeat 100 ms, a 1% drift bound.
constexpr Timing lease_timing{100, 500, 1000, 2000, 60000, false, 10000};
const j::AdmissionLimits admission{{256u << 20, 8192}, {256 * 1024, 3}, {64u << 20, 4}, 32, 3};
Limits limits() { Limits l; l.command_bytes = 1024; l.rpc_bytes = 65536; l.log_bytes = 4u << 20; l.log_entries = 1u << 16; l.control_entries = 4; l.rpc_entries = 64; return l; }
FixedConfiguration configuration(NodeId local) {
	FixedConfiguration c; c.local = local; c.voters = {1, 2, 3}; c.cluster[0] = 'O'; c.configuration[0] = 'V'; return c;
}

struct Frame { std::uint64_t at; Message message; };
struct Node {
	NodeId id = 0;
	fl::filesystem disk;
	std::unique_ptr<Worker> worker;
	std::map<NodeId, std::deque<Frame>> links;  // by sender, in order
	std::shared_ptr<j::IOOperation> io; std::uint64_t io_due = 0;
};

struct Cluster {
	std::uint64_t now = 0, persist_min, persist_max;
	std::mt19937_64 random{20261213};
	std::map<NodeId, Node> nodes;
	RequestId request = 1;
	std::uint64_t persists = 0;
	bool measuring = false;
	// Measured while writing: answer delays of appends without entries, and lease left.
	std::map<std::pair<NodeId, Token>, std::uint64_t> arrived;  // (follower, rpc) -> arrival
	std::set<std::pair<NodeId, Token>> granted;  // (follower, rpc) of grants measured
	std::vector<std::uint64_t> delays;
	std::vector<std::int64_t> leader_left, grant_left;
	std::uint64_t lapses = 0;
	// Frames a follower's Worker refused (Busy) while measuring, by what the refused frame held:
	// entries, a commit to learn, or neither.
	std::uint64_t refused_entries = 0, refused_commit = 0, refused_other = 0;

	Cluster(std::uint64_t min, std::uint64_t max) : persist_min(min), persist_max(max) {
		for (NodeId id = 1; id <= 3; ++id) {
			auto& n = nodes[id]; n.id = id;
			n.disk.make_directory("group");
			WorkerLimits scheduling{16, 128}; scheduling.async_storage = true;
			n.worker = std::make_unique<Worker>(std::make_shared<fl::io>(n.disk, "group"), configuration(id), admission, limits(), lease_timing, scheduling);
			j::Identity identity{'O', static_cast<char>(id)}; n.worker->create(identity);
		}
	}
	// Distinct election delays within [election_min, election_max]: node 1 campaigns first.
	static std::uint64_t delay(NodeId id) { return 1000 + 400 * (id - 1); }
	Node& node(NodeId id) { return nodes.at(id); }
	NodeId leader() {
		for (auto& [id, n] : nodes) { if (n.worker->role() == Role::Leader) { return id; } }
		return 0;
	}
	void drain(Node& n) {
		for (auto& action : n.worker->take_actions()) {
			if (auto send = std::get_if<Send>(&action)) {
				if (auto response = std::get_if<AppendResponse>(&send->message); response && measuring) {
					auto it = arrived.find({n.id, response->rpc});
					if (it != arrived.end()) { delays.push_back(now - it->second); arrived.erase(it); }
				}
				node(send->peer).links[n.id].push_back({now + 1, send->message});
			} else if (auto range = std::get_if<Committed>(&action)) {
				n.worker->applied({range->entries.back().index});
			} else if (auto fenced = std::get_if<Fenced>(&action)) {
				check(false, "node " + std::to_string(n.id) + " fenced: " + fenced->reason);
			}
		}
	}
	// Runs the Worker until it waits, its inputs admitted before each turn as the Driver's step
	// delivers them: a storage operation completes once its latency has passed.
	void pump(Node& n) {
		for (int i = 0; i < 256; ++i) {
			if (!n.io && (n.io = n.worker->take_io_operation())) {
				n.io_due = now + persist_min + random() % (persist_max - persist_min + 1); ++persists;
			}
			bool completed = false;
			if (n.io && now >= n.io_due) { j::drive_synchronously(*n.io); n.io.reset(); completed = true; }
			if (n.worker->ready()) { admit(n); }
			const auto result = n.worker->run_one(Tick{now, delay(n.id)});
			drain(n);
			if (!completed && (result == TurnResult::Idle || result == TurnResult::Blocked || result == TurnResult::IOPending)) { return; }
		}
	}
	// Each link's frames in order; a refused frame holds the rest of its link.
	void admit(Node& n) {
		for (auto& [from, link] : n.links) {
			while (!link.empty() && link.front().at <= now) {
				auto& frame = link.front();
				const auto* append = std::get_if<AppendRequest>(&frame.message);
				if (append && measuring && append->entries.empty() && n.worker->role() == Role::Follower) { arrived.try_emplace({n.id, append->rpc}, frame.at); }
				Event event = Receive{from, frame.message, {}, frame.at};
				const auto result = n.worker->try_submit_retained(event);
				drain(n);
				// The lease a grant leaves, at the first attempt to hand its append over: the newest
				// entry's end, whatever the follower has applied.
				if (append && append->lease.remaining && measuring && n.worker->role() == Role::Follower && granted.insert({n.id, append->rpc}).second) {
					grant_left.push_back(std::int64_t(n.worker->lease_until(std::numeric_limits<Index>::max())) - std::int64_t(now));
				}
				if (result == SubmitResult::Busy || result == SubmitResult::Pressure) {
					if (append && measuring && n.worker->role() == Role::Follower) {
						if (!append->entries.empty()) { ++refused_entries; } else if (append->commit > n.worker->committed()) { ++refused_commit; } else { ++refused_other; }
					}
					break;
				}
				link.pop_front();
			}
			drain(n);
		}
	}
	void pass() {
		for (auto& [id, n] : nodes) {
			if (!n.worker->ready()) { pump(n); continue; }
			admit(n); pump(n);
		}
		if (measuring) {
			if (auto id = leader()) {
				auto& w = *node(id).worker;
				const auto left = std::int64_t(w.lease_until(w.applied_index())) - std::int64_t(now);
				leader_left.push_back(left);
				if (left <= 0) { ++lapses; }
			}
		}
		++now;
	}
};

template <class T> T percentile(std::vector<T> values, double p) {
	if (values.empty()) { return T{}; }
	std::sort(values.begin(), values.end());
	return values[std::min(values.size() - 1, std::size_t(p * double(values.size())))];
}

}  // namespace

int main(int argc, char** argv) {
	const std::uint64_t persist_min = argc > 2 ? std::strtoull(argv[1], nullptr, 10) : 300, persist_max = argc > 2 ? std::strtoull(argv[2], nullptr, 10) : 600;
	Cluster c(persist_min, persist_max);
	// Open, start and elect node 1.
	while (c.now < 30000) {
		c.pass();
		bool all = true;
		for (auto& [id, n] : c.nodes) { all &= n.worker->ready(); }
		if (all) { break; }
	}
	// Start and each peer's limits, retried while a storage operation holds the Worker.
	for (auto& [id, n] : c.nodes) {
		std::vector<Event> opening{Start{1000 + id}};
		for (NodeId peer = 1; peer <= 3; ++peer) { if (peer != id) { opening.push_back(PeerLimits{peer, limits()}); } }
		for (auto& event : opening) {
			while (c.now < 30000 && n.worker->try_submit(event) != SubmitResult::Accepted) { c.pass(); }
		}
		check(c.now < 30000, "node " + std::to_string(id) + " starts");
	}
	while (c.now < 60000 && !c.leader()) { c.pass(); }
	const NodeId elected = c.leader();
	check(elected != 0, "a leader is elected");
	if (!elected) { std::printf("FAILED\n"); return 1; }
	// Steady writes: one more every 20 ms, each retried until the leader takes it, as a host's
	// writers do; measured once a lease has had two seconds to settle.
	const auto start = c.now, settle = start + 2000, end = settle + 10000;
	std::uint64_t written = 0, waiting = 0, changes = 0;
	while (c.now < end) {
		if (c.now % 20 == 0) { ++waiting; }
		if (auto id = c.leader()) {
			while (waiting && c.node(id).worker->try_submit(Propose{c.request + 1, "w" + std::to_string(c.request + 1)}) == SubmitResult::Accepted) { ++c.request; ++written; --waiting; }
			c.drain(c.node(id));
		}
		c.measuring = c.now >= settle;
		c.pass();
		changes += c.leader() != elected;
	}
	// The writes taken drain: every one commits and applies everywhere.
	c.measuring = false;
	for (const auto drained = c.now + 3 * persist_max + 500; c.now < drained;) { c.pass(); }
	const auto& leader = *c.node(elected).worker;
	std::printf("persist %llu-%llu ms: %llu writes accepted, %llu applied at the leader, %llu storage operations\n",
		(unsigned long long)persist_min, (unsigned long long)persist_max, (unsigned long long)written, (unsigned long long)leader.applied_index(), (unsigned long long)c.persists);
	std::printf("answer delay of appends without entries: %zu answered, %zu unanswered, p50 %llu, max %llu ms\n", c.delays.size(), c.arrived.size(),
		(unsigned long long)percentile(c.delays, 0.5), (unsigned long long)(c.delays.empty() ? 0 : *std::max_element(c.delays.begin(), c.delays.end())));
	std::printf("leader lease left: min %lld, p50 %lld ms; %llu passes lapsed of %zu\n", (long long)(c.leader_left.empty() ? 0 : *std::min_element(c.leader_left.begin(), c.leader_left.end())),
		(long long)percentile(c.leader_left, 0.5), (unsigned long long)c.lapses, c.leader_left.size());
	std::printf("follower lease left at a grant: %zu grants, min %lld, p50 %lld ms\n", c.grant_left.size(),
		(long long)(c.grant_left.empty() ? 0 : *std::min_element(c.grant_left.begin(), c.grant_left.end())), (long long)percentile(c.grant_left, 0.5));
	std::printf("frames a follower refused while measuring: %llu with entries, %llu with a commit to learn, %llu other\n",
		(unsigned long long)c.refused_entries, (unsigned long long)c.refused_commit, (unsigned long long)c.refused_other);
	for (auto& [id, n] : c.nodes) {
		const auto& w = *n.worker;
		std::printf("node %llu: role %d, term %llu, leader %llu, last %llu, committed %llu, applied %llu, busy %d\n", (unsigned long long)id, int(w.role()),
			(unsigned long long)w.term(), (unsigned long long)w.leader(), (unsigned long long)w.last_index(), (unsigned long long)w.committed(), (unsigned long long)w.applied_index(), int(w.busy()));
	}
	check(changes == 0 && c.leader() == elected, "node " + std::to_string(elected) + " leads throughout: " + std::to_string(changes) + " passes under another");
	// One write per leader persist at most (pipeline 1: the leader takes none while it persists);
	// a write and its commit are two persists, so at least one per three of the slowest.
	check(written >= (end - start) / (3 * persist_max), "the leader takes writes steadily: " + std::to_string(written) + " in " + std::to_string(end - start) + " ms");
	for (auto& [id, n] : c.nodes) {
		check(n.worker->applied_index() == leader.last_index() && leader.committed() == leader.last_index(),
			"every write taken commits and applies at node " + std::to_string(id) + ": applied " + std::to_string(n.worker->applied_index()) + " of " + std::to_string(leader.last_index()));
	}
	check(!c.delays.empty(), "the followers receive appends without entries while writes flow");
	for (auto delay : c.delays) {
		if (delay) { check(false, "an append without entries is answered " + std::to_string(delay) + " ms after it arrived"); break; }
	}
	check(c.arrived.empty() || std::all_of(c.arrived.begin(), c.arrived.end(), [&](const auto& a) { return c.now - a.second < 2; }),
		"every append without entries is answered: " + std::to_string(c.arrived.size()) + " not");
	check(c.lapses == 0, "the leader's lease never lapses: " + std::to_string(c.lapses) + " passes without it");
	check(!c.grant_left.empty() && *std::min_element(c.grant_left.begin(), c.grant_left.end()) > 0, "a follower holds its lease after every grant it steps");
	std::printf("%s\n", failures ? "FAILED" : "passed");
	return failures ? 1 : 0;
}
