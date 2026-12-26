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
// 1 ms passes, deterministic. Checks by value over 10 s of writes from the leader's first lease:
//   - every append without entries (a heartbeat or keepalive) a follower receives is answered in
//     the pass it arrives in;
//   - the leader's lease never lapses (lease left at every pass > 0), and ages by less than three
//     heartbeats (lease left > l_L - 300 ms): never by a storage operation;
//   - a follower's lease left after every grant it steps > 0;
//   - one leader leads throughout, holds its lease within a bound of its election, takes writes
//     steadily, and every write it takes commits and applies at every node once the writes stop.
// With `checkpoint`, every node also takes two local checkpoints while the writes flow, the first
// from a log based at 0, the second from a compacted one, the leader too, and the window runs on 10 s
// past the followers' last: a checkpoint's seconds age no lease either, and neither does a compacted
// log. With `reads`, each follower submits a read every 20 ms while measuring: a read frame holds no
// link and displaces no frame. It prints the answer delays, the leader's and the followers' lease
// left, the frames a follower refused, the reads' outcomes and the persist count; with `trace`, the
// first `trace` ms measured event by event (sends, refusals and when their frame is taken, storage
// operations, applications, the leader's lapses).
// `reads` also checks that at least 95% of the reads the followers take are ready within
// election_max, and prints each read's delay from taken to ready; `seed:N` draws other latencies.
//   usage: append_overlap_test [min max [trace]] [checkpoint] [reads] [seed:N]   (ms; default 300 600, no trace)
#include "consensus/worker.h"
#include "faultlab/faultfs.h"

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <deque>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>

using namespace kronuz::consensus;
namespace j = kronuz::journal;
namespace fl = kronuz::faultlab;

namespace {

int failures = 0;
void check(bool value, const std::string& what) {
	if (!value) { ++failures; std::printf("FAIL %s\n", what.c_str()); }
}
// A trace line: each argument printed as %llu.
template <class... T> void trace_line(const char* format, T... values) { std::printf(format, static_cast<unsigned long long>(values)...); }

// Detent's fixed-voter profile with leases: E 1,000 ms, heartbeat 100 ms, a 1% drift bound.
constexpr Timing lease_timing{100, 500, 1000, 2000, 60000, false, 10000};
constexpr std::int64_t l_L = 978;  // the leader's lease: (E - d)(1 - rho) / (1 + rho), rounded down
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
	std::mt19937_64 random;
	std::map<NodeId, Node> nodes;
	RequestId request = 1;
	std::uint64_t persists = 0;
	bool measuring = false, tracing = false;
	std::uint64_t lapse_from = 0;  // traced: when the leader's lease lapsed
	std::map<std::tuple<NodeId, NodeId, Token>, std::uint64_t> refused_at;  // traced: (node, sender, rpc) -> first refusal
	// Measured while writing: answer delays of appends without entries, and lease left.
	std::map<std::pair<NodeId, Token>, std::uint64_t> arrived;  // (follower, rpc) -> arrival
	std::set<std::pair<NodeId, Token>> granted;  // (follower, rpc) of grants measured
	std::vector<std::uint64_t> delays;
	std::vector<std::int64_t> leader_left, grant_left;
	std::uint64_t lapses = 0;
	// Frames a follower's Worker refused (Busy) while measuring, by what the refused frame held:
	// entries, a commit to learn, or neither.
	std::uint64_t refused_entries = 0, refused_commit = 0, refused_other = 0;
	// With `reads`: the followers' reads (requests from first_read up) and their outcomes.
	static constexpr RequestId first_read = 900000000;
	std::uint64_t reads_attempted = 0, reads_asked = 0, reads_ready = 0;  // asked, taken by a Worker, ready
	std::map<RejectReason, std::uint64_t> reads_rejected;
	std::map<RequestId, std::uint64_t> read_taken;  // when each was taken
	std::vector<std::uint64_t> read_delays;  // taken to ready

	Cluster(std::uint64_t min, std::uint64_t max, std::uint64_t seed) : persist_min(min), persist_max(max), random(seed) {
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
				if (auto r = std::get_if<AppendRequest>(&send->message); r && tracing) {
					trace_line("%llu send %llu->%llu rpc %llu previous %llu entries %llu commit %llu remaining %llu\n", now, n.id, send->peer, r->rpc, r->previous, r->entries.size(), r->commit, r->lease.remaining);
				} else if (auto a = std::get_if<AppendResponse>(&send->message); a && tracing) {
					trace_line("%llu answer %llu->%llu rpc %llu success %llu matched %llu\n", now, n.id, send->peer, a->rpc, a->success, a->matched);
				}
				if (auto response = std::get_if<AppendResponse>(&send->message); response && measuring) {
					auto it = arrived.find({n.id, response->rpc});
					if (it != arrived.end()) { delays.push_back(now - it->second); arrived.erase(it); }
				}
				node(send->peer).links[n.id].push_back({now + 1, send->message});
			} else if (auto range = std::get_if<Committed>(&action)) {
				if (tracing) { trace_line("%llu applies %llu through %llu\n", now, n.id, range->entries.back().index); }
				n.worker->applied({range->entries.back().index});
			} else if (auto ready = std::get_if<ReadReady>(&action); ready && ready->request >= first_read) { ++reads_ready; read_delays.push_back(now - read_taken[ready->request]);
			} else if (auto reject = std::get_if<Reject>(&action); reject && reject->request >= first_read) { ++reads_rejected[reject->reason];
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
				if (tracing) { trace_line("%llu persist %llu until %llu, busy %llu, applied %llu, committed %llu\n", now, n.id, n.io_due, n.worker->busy(), n.worker->applied_index(), n.worker->committed()); }
			}
			bool completed = false;
			if (n.io && now >= n.io_due) { j::drive_synchronously(*n.io); n.io.reset(); completed = true; }
			if (n.worker->ready()) { admit(n); }
			const auto result = n.worker->run_one(Tick{now, delay(n.id)});
			drain(n);
			if (!completed && (result == TurnResult::Idle || result == TurnResult::Blocked || result == TurnResult::IOPending)) { return; }
		}
	}
	// Traced: a frame's first refusal, and how long after it the frame is taken.
	void trace_refusal(Node& n, NodeId from, const Message& message, SubmitResult result) {
		const auto* request = std::get_if<AppendRequest>(&message);
		const auto* response = std::get_if<AppendResponse>(&message);
		const auto key = std::make_tuple(n.id, from, request ? request->rpc : response ? response->rpc : 0);
		if (result == SubmitResult::Busy || result == SubmitResult::Pressure) {
			if (!refused_at.try_emplace(key, now).second) { return; }
			if (request) { trace_line("%llu refused %llu<-%llu rpc %llu previous %llu entries %llu commit %llu, committed %llu\n", now, n.id, from, request->rpc, request->previous, request->entries.size(), request->commit, n.worker->committed()); }
			else if (response) { trace_line("%llu refused %llu<-%llu answer rpc %llu success %llu matched %llu\n", now, n.id, from, response->rpc, response->success, response->matched); }
			else { trace_line("%llu refused %llu<-%llu another message\n", now, n.id, from); }
		} else if (auto it = refused_at.find(key); it != refused_at.end()) {
			trace_line("%llu taken %llu<-%llu rpc %llu after %llu ms\n", now, n.id, from, std::get<2>(key), now - it->second);
			refused_at.erase(it);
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
				if (tracing) { trace_refusal(n, from, frame.message, result); }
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
				if (tracing && left <= 0 && !lapse_from) {
					lapse_from = now;
					trace_line("%llu lapse at leader %llu, busy %llu, applied %llu, committed %llu, lease over its log until %llu, storage until %llu\n", now, id, w.busy(),
						w.applied_index(), w.committed(), w.lease_until(w.last_index()), node(id).io ? node(id).io_due : 0);
				}
				if (left > 0 && lapse_from) { trace_line("%llu lapse ends after %llu ms\n", now, now - lapse_from); lapse_from = 0; }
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
	bool checkpointing = false, reading = false;
	std::uint64_t seed = 20261213;  // the persist latencies' draw
	for (; argc > 1; --argc) {
		const std::string_view last = argv[argc - 1];
		if (last == "checkpoint") { checkpointing = true; } else if (last == "reads") { reading = true; }
		else if (last.starts_with("seed:")) { seed = std::strtoull(last.data() + 5, nullptr, 10); } else { break; }
	}
	const std::uint64_t persist_min = argc > 2 ? std::strtoull(argv[1], nullptr, 10) : 300, persist_max = argc > 2 ? std::strtoull(argv[2], nullptr, 10) : 600;
	const std::uint64_t trace = argc > 3 ? std::strtoull(argv[3], nullptr, 10) : 0;
	Cluster c(persist_min, persist_max, seed);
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
	// writers do; measured for 10 s from when the leader holds its lease, at least 2 s after its
	// election. Its term's first commit takes three storage stages, each of which may first wait out
	// a maintenance operation as slow as a persist: eight of the slowest and a second bound the wait.
	const auto start = c.now, earliest = start + 2000, latest = earliest + 8 * persist_max + 1000;
	std::uint64_t settle = 0, written = 0, waiting = 0, changes = 0;
	// With `checkpoint`: each node's checkpoints, the leader's too, one at a time, each through its
	// applied index once it applied two past its base. A checkpoint's dozen storage operations may
	// each wait out a persist: twenty of the slowest bound each of the followers'.
	struct Checkpoints { unsigned taken = 0; std::optional<CheckpointId> id; Index base = 0; std::uint64_t from = 0; };
	std::map<NodeId, Checkpoints> checkpoints;
	std::uint64_t compacted = 0;  // when every follower took both
	const auto checkpoint_bound = 2 * 20 * persist_max;
	// The leader's commit stall: how long its commit index stays put with entries above it, the
	// longest while its own checkpoint is active.
	Index stall_commit = 0; std::uint64_t stall_since = 0, stall_checkpoint = 0;
	const auto window_end = [&] { return !checkpointing ? settle + 10000 : compacted ? std::max(settle, compacted) + 10000 : settle + checkpoint_bound; };
	const auto checkpoint = [&] {
		for (auto& [id, n] : c.nodes) {
			auto& w = *n.worker;
			auto& k = checkpoints[id];
			if (k.taken == 2 || !w.ready()) { continue; }
			if (k.id) {
				if (w.checkpoint_active(*k.id)) { continue; }
				check(w.base_index() > k.base, "node " + std::to_string(id) + "'s checkpoint " + std::to_string(k.taken + 1) + " compacts its log: base " + std::to_string(w.base_index()));
				std::printf("node %llu checkpoint %u: base %llu, %llu-%llu ms into the window\n", (unsigned long long)id, k.taken + 1, (unsigned long long)w.base_index(),
					(unsigned long long)(k.from - settle), (unsigned long long)(c.now - settle));
				k.id.reset(); ++k.taken;
				if (k.taken == 2 && !compacted && std::all_of(c.nodes.begin(), c.nodes.end(), [&](const auto& m) { return m.first == elected || checkpoints[m.first].taken == 2; })) { compacted = c.now; }
				continue;
			}
			const auto through = w.applied_index();
			if (through < w.base_index() + 2 || !w.term_at(through)) { continue; }
			if (auto reserved = w.reserve_checkpoint(1024)) {
				w.attach_capture(*reserved, {900000 + 10 * id + k.taken, through, *w.term_at(through), w.epoch()});
				w.offer_application_chunk(*reserved, "", true);
				k.id = reserved; k.base = w.base_index(); k.from = c.now;
			}
		}
	};
	while (!settle || c.now < window_end()) {
		if (c.now % 20 == 0) { ++waiting; }
		if (auto id = c.leader()) {
			while (waiting && c.node(id).worker->try_submit(Propose{c.request + 1, "w" + std::to_string(c.request + 1)}) == SubmitResult::Accepted) { ++c.request; ++written; --waiting; }
			c.drain(c.node(id));
		}
		if (const auto& w = *c.node(elected).worker; !settle && c.now >= earliest && (w.lease_until(w.applied_index()) > c.now || c.now >= latest)) { settle = c.now; }
		c.measuring = settle != 0;
		c.tracing = c.measuring && c.now < settle + trace;
		if (reading && c.measuring && c.now % 20 == 0) {
			for (auto& [id, n] : c.nodes) {
				if (id == elected) { continue; }
				++c.reads_attempted;  // one per follower each 20 ms, whether its Worker takes it or not
				if (!n.worker->ready()) { continue; }
				if (n.worker->try_submit(Read{Cluster::first_read + c.reads_asked}) == SubmitResult::Accepted) { c.read_taken[Cluster::first_read + c.reads_asked] = c.now; ++c.reads_asked; }
				c.drain(n);
			}
		}
		if (checkpointing && c.measuring) { checkpoint(); }
		c.pass();
		changes += c.leader() != elected;
		if (c.measuring) {
			const auto& w = *c.node(elected).worker;
			const auto& k = checkpoints[elected];
			if (w.committed() != stall_commit || w.last_index() == w.committed()) { stall_commit = w.committed(); stall_since = c.now; }
			else if (k.id && w.checkpoint_active(*k.id)) { stall_checkpoint = std::max(stall_checkpoint, c.now - stall_since); }
		}
	}
	const auto end = c.now;
	// The writes taken drain: every one commits and applies everywhere. Each of a write's four
	// storage stages (the leader's entry, a follower's, the leader's commit, a follower's) may first
	// wait out a maintenance operation as slow as a persist: eight of the slowest and a second.
	c.measuring = false;
	const auto& leader = *c.node(elected).worker;
	const auto drained = [&] {
		return leader.committed() == leader.last_index() &&
			std::all_of(c.nodes.begin(), c.nodes.end(), [&](const auto& n) { return n.second.worker->applied_index() == leader.last_index(); });
	};
	for (const auto until = c.now + 8 * persist_max + 1000; c.now < until && !drained();) { c.pass(); }
	std::printf("persist %llu-%llu ms: %llu writes accepted, %llu applied at the leader, %llu storage operations\n",
		(unsigned long long)persist_min, (unsigned long long)persist_max, (unsigned long long)written, (unsigned long long)leader.applied_index(), (unsigned long long)c.persists);
	std::printf("answer delay of appends without entries: %zu answered, %zu unanswered, p50 %llu, max %llu ms\n", c.delays.size(), c.arrived.size(),
		(unsigned long long)percentile(c.delays, 0.5), (unsigned long long)(c.delays.empty() ? 0 : *std::max_element(c.delays.begin(), c.delays.end())));
	std::printf("leader lease left: min %lld, p50 %lld ms; %llu passes lapsed of %zu\n", (long long)(c.leader_left.empty() ? 0 : *std::min_element(c.leader_left.begin(), c.leader_left.end())),
		(long long)percentile(c.leader_left, 0.5), (unsigned long long)c.lapses, c.leader_left.size());
	std::printf("follower lease left at a grant: %zu grants, min %lld, p50 %lld ms\n", c.grant_left.size(),
		(long long)(c.grant_left.empty() ? 0 : *std::min_element(c.grant_left.begin(), c.grant_left.end())), (long long)percentile(c.grant_left, 0.5));
	if (reading) {
		std::printf("follower reads: %llu attempted, %llu taken, %llu ready, rejected:", (unsigned long long)c.reads_attempted, (unsigned long long)c.reads_asked, (unsigned long long)c.reads_ready);
		for (const auto& [reason, count] : c.reads_rejected) { std::printf(" reason %d x %llu", int(reason), (unsigned long long)count); }
		std::printf("\n");
		const auto within = [&](std::uint64_t bound) { return std::size_t(std::count_if(c.read_delays.begin(), c.read_delays.end(), [&](auto delay) { return delay <= bound; })); };
		std::printf("read delay: p50 %llu, p95 %llu, max %llu ms; within election_max %zu, within l_L %zu\n", (unsigned long long)percentile(c.read_delays, 0.5),
			(unsigned long long)percentile(c.read_delays, 0.95), (unsigned long long)(c.read_delays.empty() ? 0 : *std::max_element(c.read_delays.begin(), c.read_delays.end())),
			within(lease_timing.election_max), within(l_L));
		// A read needs no storage at any step (read-lease.md, "Reads while persisting"): nearly
		// every read a follower takes is ready before its deadline, election_max after it left.
		check(c.reads_asked > 0 && 100 * within(lease_timing.election_max) >= 95 * c.reads_asked,
			"at least 95% of the followers' reads are ready within election_max: " + std::to_string(within(lease_timing.election_max)) + " of " + std::to_string(c.reads_asked));
	}
	std::printf("frames a follower refused while measuring: %llu with entries, %llu with a commit to learn, %llu other\n",
		(unsigned long long)c.refused_entries, (unsigned long long)c.refused_commit, (unsigned long long)c.refused_other);
	for (auto& [id, n] : c.nodes) {
		const auto& w = *n.worker;
		std::printf("node %llu: role %d, term %llu, leader %llu, last %llu, committed %llu, applied %llu, busy %d\n", (unsigned long long)id, int(w.role()),
			(unsigned long long)w.term(), (unsigned long long)w.leader(), (unsigned long long)w.last_index(), (unsigned long long)w.committed(), (unsigned long long)w.applied_index(), int(w.busy()));
	}
	if (checkpointing) {
		std::printf("leader commit stall while its checkpoint is active: max %llu ms\n", (unsigned long long)stall_checkpoint);
		// A held answer steps at the leader's first turn that does not wait (read-lease.md, "The lease
		// step"): through its checkpoint the commit stalls at most as long as one checkpoint takes.
		check(stall_checkpoint <= 20 * persist_max, "the leader's commit stalls through its checkpoint at most twenty of the slowest storage operations: " + std::to_string(stall_checkpoint) + " ms");
		check(compacted != 0, "each follower takes two checkpoints within " + std::to_string(checkpoint_bound) + " ms of the window's start");
		check(checkpoints[elected].taken >= 1, "the leader takes a checkpoint in the window: " + std::to_string(checkpoints[elected].taken));
	}
	check(changes == 0 && c.leader() == elected, "node " + std::to_string(elected) + " leads throughout: " + std::to_string(changes) + " passes under another");
	check(settle < latest, "node " + std::to_string(elected) + " holds its lease within eight of the slowest storage operations and 3 s of its election: at " + std::to_string(settle - start) + " ms");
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
	// Each peer hears a frame each heartbeat, two at most with a flight out, and answers it at once:
	// the leader's anchor ages by two heartbeats and a round trip, never by a storage operation.
	const auto least = l_L - 3 * std::int64_t(lease_timing.heartbeat);
	const auto lowest = c.leader_left.empty() ? 0 : *std::min_element(c.leader_left.begin(), c.leader_left.end());
	check(lowest > least, "the leader's lease ages by less than three heartbeats: " + std::to_string(l_L - lowest) + " ms at most");
	check(!c.grant_left.empty() && *std::min_element(c.grant_left.begin(), c.grant_left.end()) > 0, "a follower holds its lease after every grant it steps");
	std::printf("%s\n", failures ? "FAILED" : "passed");
	return failures ? 1 : 0;
}
