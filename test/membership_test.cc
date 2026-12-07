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

// Track C, C1 regressions from the architect's review (M1-M6, condition 5): a small
// deterministic cluster of Cores in which disk batches complete at once, applications apply
// at once, messages travel through one FIFO, and links can be cut in one direction. Each event
// the cluster admits is audited against its Worker admission plan (admission.h). The lone-voter
// handoff also runs on Workers over PosixIO, where an unfunded Persist fences.
#include "consensus/admission.h"
#include "consensus/checkpoint.h"
#include "consensus/core.h"
#include "consensus/membership.h"
#include "consensus/snapshot.h"
#include "consensus/storage.h"
#include "consensus/transport/codec.h"
#include "consensus/worker.h"
#include "completion/posix.h"

#include <algorithm>
#include <cstdio>
#include <deque>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <type_traits>
#include <vector>

#include <sys/stat.h>
#include <unistd.h>

using namespace kronuz::consensus;

namespace {

int checks = 0, failures = 0;
void check(bool value, const char* what) {
	++checks;
	if (!value) { ++failures; std::fprintf(stderr, "FAIL: %s\n", what); }
}
constexpr Timing compact{20, 40, 100, 200, 60000};
template <class F> bool throws_invalid(F&& f) {
	try { f(); return false; } catch (const std::invalid_argument&) { return true; }
}

template <class T> const T* first(const Actions& actions) {
	for (const auto& a : actions) { if (auto v = std::get_if<T>(&a)) { return v; } }
	return nullptr;
}
inline FixedConfiguration founding_config(NodeId local, std::size_t voters = 3) {
	FixedConfiguration c; c.cluster[0] = 'P'; c.configuration[0] = 'R'; c.local = local;
	for (NodeId v = 1; v <= voters; ++v) { c.voters.push_back(v); }
	return c;
}
inline FixedConfiguration joiner_config(NodeId local) { auto c = founding_config(local); c.voters.clear(); return c; }

struct ProbeNode {
	NodeId id;
	FixedConfiguration config;
	Limits limits;
	std::unique_ptr<Core> core;
	std::vector<std::string> applied;
	std::vector<Actions> log;  // every action batch, for inspection
	bool down = false;
	std::optional<PersistCheckpoint> last_checkpoint;
	std::optional<PersistInstall> last_install;
	std::vector<SnapshotNeeded> snapshots;
	std::uint64_t appends_received = 0;
};
struct ProbeEnvelope { NodeId from, to; Message message; };

// The admission row an event is planned under (admission.h's plan_event).
const char* admission_row(const Event& event) {
	if (auto receive = std::get_if<Receive>(&event)) {
		return std::visit([](const auto& message) -> const char* {
			using M = std::decay_t<decltype(message)>;
			if constexpr (std::is_same_v<M, AppendRequest>) { return "AppendRequest"; }
			else if constexpr (std::is_same_v<M, AppendResponse>) { return "AppendResponse"; }
			else if constexpr (std::is_same_v<M, VoteRequest>) { return "VoteRequest"; }
			else if constexpr (std::is_same_v<M, VoteResponse>) { return "VoteResponse"; }
			else if constexpr (std::is_same_v<M, PreVoteRequest>) { return "PreVoteRequest"; }
			else if constexpr (std::is_same_v<M, PreVoteResponse>) { return "PreVoteResponse"; }
			else if constexpr (std::is_same_v<M, TimeoutNow>) { return "TimeoutNow"; }
			else if constexpr (std::is_same_v<M, Gone>) { return "Gone"; }
			else if constexpr (std::is_same_v<M, SnapshotResponse>) { return "SnapshotResponse"; }
			else if constexpr (std::is_same_v<M, InstallRequest>) { return "InstallRequest"; }
			else if constexpr (std::is_same_v<M, InstallRequestResponse>) { return "InstallRequestResponse"; }
			else if constexpr (std::is_same_v<M, ReadIndexRequest>) { return "ReadIndexRequest"; }
			else if constexpr (std::is_same_v<M, ReadIndexResponse>) { return "ReadIndexResponse"; }
			else { return "Receive"; }
		}, receive->message);
	}
	if (std::holds_alternative<Tick>(event)) { return "Tick"; }
	if (std::holds_alternative<Start>(event)) { return "Start"; }
	if (std::holds_alternative<Propose>(event)) { return "Propose"; }
	if (std::holds_alternative<ChangeMembership>(event)) { return "ChangeMembership"; }
	if (std::holds_alternative<AppendNoOp>(event)) { return "AppendNoOp"; }
	return "other";
}
// Per row, the most Persists one admission of it funded (its step and their completions).
std::map<std::string, std::size_t> admission_continuations;

class ProbeCluster {
public:
	std::map<NodeId, ProbeNode> nodes;
	std::deque<ProbeEnvelope> wire;
	std::set<std::pair<NodeId, NodeId>> cut;  // (from, to) dropped
	std::uint64_t now = 0;
	RequestId request = 1000;
	std::map<std::pair<NodeId, NodeId>, std::uint64_t> sent_appends;  // (from, to) count
	// The admitted event's pack, as the Worker reserves it (worker.h's submit): its Persists
	// draw on it in order, each within its slot's bytes.
	struct Pack { const char* row; EventAdmissionPlan plan; std::size_t next = 0; };
	std::map<NodeId, Pack> packs;

	// Steps an event as a Worker admits it: planned first, then every Persist it and its
	// completions emit is funded by that plan. A leader's Tick plans only its D3 removal.
	void admit(NodeId id, Event event) {
		auto& n = nodes.at(id);
		const char* row = admission_row(event);
		std::optional<EventAdmissionPlan> plan;
		try { plan = plan_event(event, n.core->busy(), n.limits); } catch (const std::exception&) {}  // the Worker refuses it
		if (plan && std::holds_alternative<Propose>(event)) { plan->count = 0; }  // the staged batch pays
		if (plan && n.core->role() == Role::Leader && std::holds_alternative<Tick>(event)) {
			auto removal = n.core->removal();
			plan = removal ? plan_event(ChangeMembership{0, std::move(*removal)}, false, n.limits) : EventAdmissionPlan{};
		}
		if (plan) { packs[id] = Pack{row, *plan}; }
		consume(id, n.core->step(std::move(event)));
		if (auto pack = packs.extract(id)) {
			auto& most = admission_continuations[row];
			most = std::max(most, pack.mapped().next);
		}
	}
	// A batch that carries proposals is the staged batch's (its own permit); its commit
	// continuation funds the next Persist once the pack is spent.
	void fund(NodeId id, const StorageBatch& batch) {
		auto found = packs.find(id);
		if (found == packs.end()) { return; }  // a step the test made directly
		auto& pack = found->second;
		const bool proposals = core(id).role() == Role::Leader && batch.log &&
			std::any_of(batch.log->entries.begin(), batch.log->entries.end(), [](const Entry& e) { return e.kind == EntryKind::Command; });
		if (proposals) {
			if (pack.next >= pack.plan.count) { pack.plan = {}; pack.plan.appends[0] = {kronuz::journal::AdmissionClass::Control, storage_batch_size(true, false)}; pack.plan.count = 1; pack.next = 0; }
			return;
		}
		const auto bytes = storage_batch_size(batch);
		const bool funded = pack.next < pack.plan.count && bytes <= pack.plan.appends[pack.next].encoded_bytes;
		const auto what = std::string(pack.row) + " at node " + std::to_string(id) + " funds its Persist " + std::to_string(pack.next + 1) +
			" (" + std::to_string(bytes) + " bytes; the plan reserves " + std::to_string(pack.plan.count) + ")";
		check(funded, what.c_str());
		++pack.next;
	}

	ProbeNode& add(NodeId id, FixedConfiguration config, RecoveredState state, Limits limits = {}) {
		auto& n = nodes[id];
		n.id = id; n.config = config; n.limits = limits;
		n.core = std::make_unique<Core>(config, std::move(state), limits, compact);
		admit(id, Tick{now, 100 + 20 * id});
		admit(id, Start{});
		return n;
	}
	ProbeNode& add_founding(NodeId id, std::size_t voters = 3, Limits limits = {}) {
		RecoveredState s; s.configuration = founding_config(id, voters);
		return add(id, founding_config(id, voters), std::move(s), limits);
	}
	ProbeNode& add_joiner(NodeId id, Limits limits = {}) {
		RecoveredState s; s.configuration = joiner_config(id); s.membership = Membership{};
		return add(id, joiner_config(id), std::move(s), limits);
	}
	Core& core(NodeId id) { return *nodes.at(id).core; }
	void consume(NodeId id, Actions actions) {
		auto& n = nodes.at(id);
		n.log.push_back(actions);
		for (auto& a : actions) {
			if (auto p = std::get_if<Persist>(&a)) {
				fund(id, p->batch);
				consume(id, n.core->step(Persisted{p->token}));
			} else if (auto s = std::get_if<Send>(&a)) {
				if (std::holds_alternative<AppendRequest>(s->message)) { ++sent_appends[{id, s->peer}]; }
				wire.push_back({id, s->peer, s->message});
			} else if (auto c = std::get_if<Committed>(&a)) {
				for (const auto& e : c->entries) { if (e.kind == EntryKind::Command) { n.applied.push_back(e.payload); } }
				consume(id, n.core->step(Applied{c->entries.back().index}));
			} else if (auto pc = std::get_if<PersistCheckpoint>(&a)) {
				n.last_checkpoint = *pc;
				consume(id, n.core->step(Persisted{pc->token}));
			} else if (auto pi = std::get_if<PersistInstall>(&a)) {
				n.last_install = *pi;
			} else if (auto sn = std::get_if<SnapshotNeeded>(&a)) {
				n.snapshots.push_back(*sn);
			}
		}
	}
	void pump(std::size_t bound = 100000) {
		while (!wire.empty() && bound--) {
			auto e = std::move(wire.front()); wire.pop_front();
			if (!nodes.contains(e.to)) { continue; }
			auto& n = nodes.at(e.to);
			if (n.down || nodes.at(e.from).down || cut.contains({e.from, e.to})) { continue; }
			if (std::holds_alternative<AppendRequest>(e.message)) { ++n.appends_received; }
			admit(e.to, Tick{now, 100 + 20 * e.to});
			admit(e.to, Receive{e.from, std::move(e.message)});
		}
	}
	void tick(std::uint64_t dt = 10) {
		now += dt;
		for (auto& [id, n] : nodes) { if (!n.down) { admit(id, Tick{now, 100 + 20 * id}); } }
		pump();
	}
	void run(std::uint64_t ms) { for (std::uint64_t t = 0; t < ms; t += 10) { tick(10); } }
	std::optional<NodeId> leader() {
		std::optional<NodeId> best;
		for (auto& [id, n] : nodes) {
			if (!n.down && n.core->role() == Role::Leader && (!best || n.core->term() > core(*best).term())) { best = id; }
		}
		return best;
	}
	// Proposes on the current leader and runs until it applies; true once applied.
	bool commit_one(const std::string& command, std::uint64_t ms = 5000) {
		for (std::uint64_t t = 0; t < ms; t += 10) {
			if (auto l = leader(); l && !core(*l).busy()) {
				auto& n = nodes.at(*l);
				if (std::find(n.applied.begin(), n.applied.end(), command) != n.applied.end()) { return true; }
				admit(*l, Propose{++request, command});
			}
			tick(10);
		}
		for (auto& [id, n] : nodes) { if (std::find(n.applied.begin(), n.applied.end(), command) != n.applied.end()) { return true; } }
		return false;
	}
	bool change(NodeId leader_id, Membership next, RejectReason* reason = nullptr) {
		auto& log = nodes.at(leader_id).log;
		const auto from = log.size();
		admit(leader_id, ChangeMembership{++request, std::move(next)});
		auto r = from < log.size() ? first<Reject>(log[from]) : nullptr;
		const bool refused = r != nullptr;
		if (r && reason) { *reason = r->reason; }
		pump();
		return !refused;
	}
};

// Leaders and transfers converge within this many simulated milliseconds.
ProbeCluster founded(std::size_t voters = 3, Limits limits = {}) {
	ProbeCluster c;
	for (NodeId id = 1; id <= voters; ++id) { c.add_founding(id, voters, limits); }
	c.now = 100; c.consume(1, c.core(1).step(Tick{c.now, 100}));  // node 1's timer fires first
	c.run(400);
	return c;
}

// M1: a promoted learner that does not yet hold its promotion still votes (Raft §4.1), so
// the survivors of its old leader elect one.
void promotion_window(bool only_two) {
	auto c = founded();
	c.add_joiner(4);
	check(c.leader() == 1u && c.commit_one("before"), "node 1 leads and commits");
	Membership with4 = c.core(1).membership();
	with4.members.push_back({4, 4, MemberRole::Learner}); with4.next_incarnation = 5;
	check(c.change(1, with4), "the leader adds learner 4");
	c.run(500);
	c.cut.insert({1, 4});
	if (only_two) { c.cut.insert({1, 3}); }
	Membership promoted = c.core(1).membership();
	for (auto& x : promoted.members) { if (x.incarnation == 4) { x.role = MemberRole::Voter; } }
	check(c.change(1, promoted), "the leader promotes 4");
	c.run(300);
	check(!votes_in(c.core(4).membership(), 4), "4 does not yet hold its promotion");
	c.nodes.at(1).down = true;
	c.cut.clear();
	c.run(5000);
	check(c.leader().has_value() && c.commit_one("after"), only_two ? "with the promotion uncommitted on 2, the survivors elect and commit" : "with the promotion committed, the survivors elect and commit");
}

// M2: a joiner installs only a snapshot that names its base membership, and reopens from it;
// it cannot checkpoint below the entry that names its membership.
bool reopens(const FixedConfiguration& config, const RecoveredState& state) {
	try {
		kronuz::journal::ArtifactDescriptor application{{'A'}, 0, kronuz::journal::crc32c("")};
		auto bundle = decode_checkpoint(encode_checkpoint(state, 1, application), config, 1, application);
		Core reopened(config, bundle.state, {}, compact);
		return true;
	} catch (const std::exception&) {
		return false;
	}
}
void joiner_install_and_checkpoint() {
	auto c = founded();
	for (int i = 0; i < 5; ++i) { c.commit_one("c" + std::to_string(i)); }
	auto& leader = c.core(1);
	c.consume(1, leader.step(LocalCheckpoint{1, 9, leader.applied(), leader.term(), founding_config(1).cluster, founding_config(1).configuration}));
	check(!leader.base_membership().has_value() && leader.snapshot_membership(4).has_value(), "a founding base is implicit for founding voters, explicit for anyone else");
	c.add_joiner(4);
	Membership with4 = leader.membership(); with4.members.push_back({4, 4, MemberRole::Learner}); with4.next_incarnation = 5;
	check(c.change(1, with4), "the leader adds learner 4");
	c.run(200);
	auto& needed = c.nodes.at(1).snapshots;
	auto request = std::find_if(needed.begin(), needed.end(), [](const SnapshotNeeded& n) { return n.peer == 4; });
	check(request != needed.end(), "the leader asks for a snapshot for learner 4");
	if (request == needed.end()) { return; }
	auto& joiner = c.core(4);
	auto unnamed = joiner.step(InstallPrepared{50, 76, 1, request->key.leader_term, founding_config(1).cluster, founding_config(1).configuration, request->key.boundary, std::nullopt});
	auto refused = first<InstallRejected>(unnamed);
	check(refused && refused->reason == InstallRejectReason::Invalid, "a joiner refuses an install that does not name its base membership");
	auto prepared = joiner.step(InstallPrepared{51, 77, 1, request->key.leader_term, founding_config(1).cluster, founding_config(1).configuration, request->key.boundary, leader.snapshot_membership(4)});
	auto install = first<PersistInstall>(prepared);
	check(install && install->state.membership && install->state.membership->members.size() == 3, "the install persists the named base membership");
	if (install) { check(reopens(joiner_config(4), install->state), "the joiner reopens from its install"); }

	auto d = founded();
	for (int i = 0; i < 3; ++i) { d.commit_one("c" + std::to_string(i)); }
	const Index before_add = d.core(1).last_index();
	d.add_joiner(4);
	Membership add4 = d.core(1).membership(); add4.members.push_back({4, 4, MemberRole::Learner}); add4.next_incarnation = 5;
	check(d.change(1, add4), "the leader adds learner 4 by append");
	d.run(500);
	auto& j = d.core(4);
	bool below = false;
	for (Term t = 1; t <= j.term(); ++t) {
		below |= first<PersistCheckpoint>(j.step(LocalCheckpoint{2, 9, before_add, t, founding_config(1).cluster, founding_config(1).configuration})) != nullptr;
	}
	check(!below, "a joiner cannot checkpoint below the entry that names its membership");
	auto above = j.step(LocalCheckpoint{3, 9, j.applied(), j.term(), founding_config(1).cluster, founding_config(1).configuration});
	auto persisted = first<PersistCheckpoint>(above);
	check(persisted && reopens(joiner_config(4), persisted->state), "a joiner checkpoints above it and reopens");
}

// M4: a membership is validated against its own limits; a group's limits stay within the
// node's; a command limit below a Configuration entry's size does not wedge the group.
void limits_and_reopen() {
	Limits node; node.members = 3;
	auto c = founded(3, node);
	c.commit_one("a");
	Membership raise = c.core(1).membership(); raise.limits = node; raise.limits->members = 5;
	check(!c.change(1, raise), "a group cannot raise members above its node's limit");
	Membership lower = c.core(1).membership(); lower.limits = node; lower.limits->command_bytes = 64;
	check(c.change(1, lower), "the group lowers command_bytes to 64");
	c.run(300);
	const Index lowered_at = c.core(1).last_index();
	Membership back = c.core(1).membership(); back.limits->command_bytes = 1 << 20;
	check(c.change(1, back), "the leader admits the next Configuration entry");
	c.run(1000);
	check(c.core(1).committed_membership().limits && c.core(1).committed_membership().limits->command_bytes == (1u << 20), "the raise commits");
	auto cp = c.core(1).step(LocalCheckpoint{2, 9, lowered_at, c.core(1).term(), founding_config(1).cluster, founding_config(1).configuration});
	auto persisted = first<PersistCheckpoint>(cp);
	check(persisted && reopens(founding_config(1), persisted->state), "the leader reopens its own log after the lowering");
}

// M5: a removed member is no longer replicated to and its snapshot is released; a leader
// that removes itself hands off by transfer.
void removal() {
	auto c = founded(4);
	c.commit_one("a");
	c.nodes.at(4).down = true;
	for (int i = 0; i < 4; ++i) { c.commit_one("b" + std::to_string(i)); }
	auto& leader = c.core(1);
	c.consume(1, leader.step(LocalCheckpoint{1, 9, leader.applied(), leader.term(), founding_config(1, 4).cluster, founding_config(1, 4).configuration}));
	c.nodes.at(4).down = false;
	c.run(300);
	auto& needed = c.nodes.at(1).snapshots;
	auto request = std::find_if(needed.begin(), needed.end(), [](const SnapshotNeeded& n) { return n.peer == 4; });
	check(request != needed.end(), "the leader asks for a snapshot for 4");
	if (request == needed.end()) { return; }
	auto key = request->key;
	c.consume(1, leader.step(SnapshotSourceReady{4, key}));
	c.nodes.at(4).down = true;
	Membership without4 = leader.membership();
	std::erase_if(without4.members, [](const Member& x) { return x.incarnation == 4; });
	check(c.change(1, without4), "the leader removes 4");
	c.run(300);
	bool released = false;
	for (const auto& batch : c.nodes.at(1).log) {
		for (const auto& a : batch) { if (auto r = std::get_if<SnapshotReleased>(&a); r && r->peer == 4 && r->reason == SnapshotReleaseReason::Removed) { released = true; } }
	}
	const auto before = c.sent_appends[{1, 4}];
	c.run(1000);
	check(released && c.sent_appends[{1, 4}] == before, "a removed member's snapshot is released and it gets no more appends");
	c.commit_one("c");
	check(first<PersistCheckpoint>(leader.step(LocalCheckpoint{2, 10, leader.applied(), leader.term(), founding_config(1, 4).cluster, founding_config(1, 4).configuration})) != nullptr, "the leader checkpoints again");

	auto d = founded();
	d.commit_one("a");
	auto& self = d.core(1);
	const Term term = self.term();
	Membership without1 = self.membership();
	std::erase_if(without1.members, [](const Member& x) { return x.incarnation == 1; });
	check(d.change(1, without1), "the leader removes itself");
	d.run(300);
	auto l = d.leader();
	check(l && *l != 1 && d.core(*l).term() == term + 1, "a self-removing leader hands off by transfer within one election");
}

// M6: a new member joins as a learner, never directly as a voter.
void direct_voter_refused() {
	auto c = founded();
	c.commit_one("a");
	Membership direct = c.core(1).membership(); direct.members.push_back({4, 4, MemberRole::Voter}); direct.next_incarnation = 5;
	RejectReason reason{};
	check(!c.change(1, direct, &reason) && reason == RejectReason::InvalidMembership, "a new member cannot join as a voter");
}

// Condition 5: a witness's truncation bound is the current leader's report, within what the
// leader committed; a lower report lowers it.
void witness_bound() {
	Membership founding{{{1, 1, MemberRole::Voter}, {2, 2, MemberRole::Voter}, {3, 3, MemberRole::Witness}}, 4, 0};
	RecoveredState state; state.configuration = founding_config(3); state.membership = founding;
	Core w(founding_config(3), state, {}, compact); w.step(Start{});
	std::vector<Entry> entries;
	for (Index i = 1; i <= 6; ++i) { entries.push_back({i, 1, i == 1 ? EntryKind::NoOp : EntryKind::Command, i == 1 ? "" : "x"}); }
	auto appended = w.step(Receive{1, AppendRequest{1, 9, 0, 0, 4, 0, entries, 5}});
	if (auto p = first<Persist>(appended)) {
		auto out = w.step(Persisted{p->token});
		if (auto committed = first<Committed>(out)) { w.step(Applied{committed->entries.back().index}); }
	}
	check(w.witness_bound() == 4, "the bound is clamped to the leader's commit");
	w.step(Receive{1, AppendRequest{1, 10, 6, 1, 6, 0, {}, 2}});
	check(w.witness_bound() == 2, "a later, lower report lowers the bound");
	check(!first<PersistCheckpoint>(w.step(LocalCheckpoint{1, 9, 4, 1, founding_config(3).cluster, founding_config(3).configuration})), "the witness refuses a checkpoint past it");
}


// T2's seeded fault "D3(a) off" (Ongaro, raft-dev, 2015): leader 1 promotes learner 5, held
// only by 1 and 5; 2, 3, and 4 elect 2, which removes 1 before committing an entry of its
// term, and commits that with 3 alone; healed, 1 wins with 4 and 5 under its promotion.
// With D3(a), 2's change waits for its term's commit, and the two never diverge.
void single_server_change() {
	auto c = founded(4);
	c.add_joiner(5);
	c.commit_one("a");
	Membership with5 = c.core(1).membership(); with5.members.push_back({5, 5, MemberRole::Learner}); with5.next_incarnation = 6;
	check(c.change(1, with5), "the leader adds learner 5");
	c.run(400);
	auto cut_off = [&](NodeId a, std::initializer_list<NodeId> others) {
		for (NodeId b : others) { c.cut.insert({a, b}); c.cut.insert({b, a}); }
	};
	cut_off(1, {2, 3, 4});
	Membership promoted = c.core(1).membership();
	for (auto& x : promoted.members) { if (x.incarnation == 5) { x.role = MemberRole::Voter; } }
	check(c.change(1, promoted), "the leader promotes 5; only 1 and 5 hold it");
	c.run(50);
	const Index at = c.core(1).last_index();
	cut_off(5, {2, 3, 4});
	c.nodes.at(1).down = true; c.nodes.at(5).down = true;
	// 3 and 4 have not heard from a leader for over election_min, but their timers have not
	// fired; 2's does, so it alone campaigns.
	c.now += 60;
	c.consume(2, c.core(2).step(Tick{c.now + 40, 100}));
	auto& two = c.core(2);
	for (int i = 0; i < 1000 && two.role() != Role::Leader && !c.wire.empty(); ++i) { c.pump(1); }
	check(two.role() == Role::Leader, "2 leads 2, 3, and 4");
	// 2's term never commits: from here 4 never hears from it.
	c.cut.insert({2, 4});
	std::erase_if(c.wire, [](const ProbeEnvelope& e) { return e.from == 2 && e.to == 4; });
	c.pump();
	Membership without1 = two.membership();
	std::erase_if(without1.members, [](const Member& x) { return x.incarnation == 1; });
	RejectReason reason{};
	const bool admitted = c.change(2, without1, &reason);
	check(!admitted && reason == RejectReason::NotReady, "2 cannot change the membership before committing an entry of its term (D3(a))");
	c.run(300);
	// 2 and 3 committed whatever they could; now only 1, 4, and 5 run.
	const Index two_committed = two.committed();
	c.nodes.at(2).down = true; c.nodes.at(3).down = true;
	c.nodes.at(1).down = false; c.nodes.at(5).down = false;
	c.cut.clear();
	c.now += 300; c.consume(1, c.core(1).step(Tick{c.now, 100}));
	c.run(1000);
	const bool diverged = c.core(1).committed() >= at && two_committed >= at && c.core(1).committed_membership() != c.core(2).committed_membership() &&
		find_member(c.core(1).committed_membership(), 1) && !find_member(c.core(2).committed_membership(), 1);
	check(!diverged, "no two members commit different memberships at one index");
}


// T4: a node that lost its disk rejoins as a new incarnation, and a replacement removes the
// old one.
void disk_lost_rejoin() {
	auto c = founded();
	c.commit_one("a");
	c.nodes.at(3).down = true;  // node 3's disk is gone for good
	c.add_joiner(4);            // it returns as incarnation 4
	auto& leader = c.core(1);
	Membership with4 = leader.membership(); with4.members.push_back({4, 4, MemberRole::Learner}); with4.next_incarnation = 5;
	check(c.change(1, with4), "the returning node joins as a learner");
	c.run(400);
	Membership replace = leader.membership();
	for (auto& x : replace.members) { if (x.incarnation == 4) { x.role = MemberRole::Voter; } }
	replace.leaving = 3;
	check(c.change(1, replace), "it replaces its old incarnation");
	c.run(600);
	const auto& now_in = leader.committed_membership();
	check(votes_in(now_in, 4) && !find_member(now_in, 3) && voter_count(now_in) == 3 && c.commit_one("b"), "the old incarnation is removed and the group commits");
}

// T4: a witness at its retained-log limit with a data voter lagging stalls commits and
// truncates nothing past what every data voter matched; once the voter returns it resumes.
void witness_at_limit() {
	Membership founding{{{1, 1, MemberRole::Voter}, {2, 2, MemberRole::Voter}, {3, 3, MemberRole::Witness}}, 4, 0};
	Limits small; small.log_entries = 24; small.control_entries = 4;
	ProbeCluster c;
	for (NodeId id : {1u, 2u, 3u}) {
		RecoveredState state; state.configuration = founding_config(id); state.membership = founding;
		c.add(id, founding_config(id), std::move(state), id == 3 ? small : Limits{});  // only the witness is short of room
	}
	c.now = 100; c.consume(1, c.core(1).step(Tick{c.now, 100}));
	c.run(400);
	check(c.leader() == 1u && c.commit_one("a"), "data voter 1 leads the 2 + witness group");
	c.nodes.at(2).down = true;
	auto& witness = c.core(3);
	bool stalled = false;
	for (int i = 0; i < 40 && !stalled; ++i) {
		stalled = !c.commit_one("w" + std::to_string(i), 300);
		// The witness checkpoints as far as its bound allows.
		if (witness.witness_bound() > witness.base_index()) {
			auto actions = witness.step(LocalCheckpoint{50u + i, 9, witness.witness_bound(), witness.term(), founding_config(3).cluster, founding_config(3).configuration});
			c.consume(3, std::move(actions));
		}
	}
	check(stalled, "with data voter 2 down, the witness fills its log and commits stall");
	check(witness.base_index() <= c.core(2).last_index(), "the witness truncated nothing past what data voter 2 holds");
	c.nodes.at(2).down = false;
	c.run(600);
	if (witness.witness_bound() > witness.base_index()) {
		auto cp = witness.step(LocalCheckpoint{90, 9, witness.witness_bound(), witness.term(), founding_config(3).cluster, founding_config(3).configuration});
		c.consume(3, std::move(cp));
	}
	check(c.commit_one("after", 3000), "once data voter 2 catches up, the witness truncates and commits resume");
}

// T4: a witness is replaced while a data voter lags: the 2 + 2 window commits on the
// leader and both witnesses, and the old witness leaves.
void witness_replaced_while_lagging() {
	Membership founding{{{1, 1, MemberRole::Voter}, {2, 2, MemberRole::Voter}, {3, 3, MemberRole::Witness}}, 4, 0};
	ProbeCluster c;
	for (NodeId id : {1u, 2u, 3u}) {
		RecoveredState state; state.configuration = founding_config(id); state.membership = founding;
		c.add(id, founding_config(id), std::move(state));
	}
	c.now = 100; c.consume(1, c.core(1).step(Tick{c.now, 100}));
	c.run(400);
	c.commit_one("a");
	c.nodes.at(2).down = true;  // data voter 2 lags
	c.add_joiner(5);
	auto& leader = c.core(1);
	Membership with5 = leader.membership(); with5.members.push_back({5, 5, MemberRole::Learner}); with5.next_incarnation = 6;
	check(c.change(1, with5), "the new witness joins as a learner");
	c.run(400);
	Membership replace = leader.membership();
	for (auto& x : replace.members) { if (x.incarnation == 5) { x.role = MemberRole::Witness; } }
	replace.leaving = 3;
	check(c.change(1, replace), "the leader replaces witness 3 with witness 5 (2 + 2 window)");
	c.run(600);
	const auto& now_in = leader.committed_membership();
	const auto w = find_member(now_in, 5);
	check(w && w->role == MemberRole::Witness && !find_member(now_in, 3) && c.commit_one("b"), "the replacement completes and the group commits with data voter 2 down");
}


// R16: a witness incarnation never becomes a data member. Its ranges were acknowledged, never
// applied, so it leaves by removal and a data member joins under a new incarnation.
void witness_stays_witness() {
	Membership founding{{{1, 1, MemberRole::Voter}, {2, 2, MemberRole::Voter}, {3, 3, MemberRole::Witness}}, 4, 0};
	ProbeCluster c;
	for (NodeId id : {1u, 2u, 3u}) {
		RecoveredState state; state.configuration = founding_config(id); state.membership = founding;
		c.add(id, founding_config(id), std::move(state));
	}
	c.now = 100; c.consume(1, c.core(1).step(Tick{c.now, 100}));
	c.run(400);
	check(c.leader() == 1u && c.commit_one("a"), "data voter 1 leads the 2 + witness group");
	auto as = [&](MemberRole role) { Membership m = c.core(1).membership(); for (auto& x : m.members) { if (x.incarnation == 3) { x.role = role; } } return m; };
	RejectReason reason{};
	check(!c.change(1, as(MemberRole::Learner), &reason) && reason == RejectReason::InvalidMembership, "the witness incarnation is not demoted to a learner");
	check(!c.change(1, as(MemberRole::Voter), &reason) && reason == RejectReason::InvalidMembership, "nor promoted to a voter");
	Membership removed = c.core(1).membership(); std::erase_if(removed.members, [](const Member& x) { return x.incarnation == 3; });
	check(c.change(1, removed), "the witness leaves by removal");
}

// M4's remainder: a leader keeps commands and group limits within every reported member's
// node limits, so members with unequal node limits never wedge.
void unequal_node_limits() {
	Limits wide; wide.command_bytes = 2 * 1024 * 1024;
	Limits narrow;  // 1 MiB commands
	ProbeCluster c;
	c.add_founding(1, 3, wide);
	c.add_founding(2, 3, narrow);
	c.add_founding(3, 3, narrow);
	c.now = 100; c.consume(1, c.core(1).step(Tick{c.now, 100}));
	c.run(400);
	auto& leader = c.core(1);
	check(c.leader() == 1u, "the node with wider limits leads");
	for (NodeId id : {2u, 3u}) { c.consume(1, leader.step(PeerLimits{id, narrow})); }
	auto big = leader.step(Propose{900, std::string(1536 * 1024, 'b')});
	check(first<Reject>(big) && first<Reject>(big)->reason == RejectReason::TooLarge, "a command above a member's node limit is refused, not wedged");
	Membership raised = leader.membership(); raised.limits = wide;
	RejectReason reason{};
	check(!c.change(1, raised, &reason) && reason == RejectReason::InvalidMembership, "group limits above a member's node limits are refused");
	check(c.commit_one(std::string(512 * 1024, 's')), "commands within every member's limits commit");
}

// Founding limits stay within the node's and survive in RFTINIT2.
void founding_limits() {
	Limits node;
	Membership founding = fixed_membership(founding_config(1)); founding.limits = node; founding.limits->command_bytes = 4096;
	auto bytes = encode_initialization(founding_config(1), founding);
	Recovery recovery(founding_config(1)); recovery.replay(1, bytes);
	auto state = recovery.finish(1);
	check(bytes.substr(0, 8) != encode_initialization(founding_config(1)).substr(0, 8) && state.membership && state.membership->limits == founding.limits,
		"an all-voter founding with limits is written as RFTINIT2 and keeps them");
	Membership above = founding; above.limits->command_bytes = node.command_bytes * 2; above.limits->rpc_bytes = node.rpc_bytes * 2;
	check(above.limits && !within(*above.limits, node), "founding limits above the node's are outside it");
}


// Condition 16: a joiner that keeps its log through an install below the entry naming its
// membership takes the membership the install names.
void joiner_retained_install() {
	RecoveredState js; js.configuration = joiner_config(4); js.membership = Membership{};
	Core joiner(joiner_config(4), std::move(js), {}, compact); joiner.step(Start{});
	Membership founding = fixed_membership(founding_config(1));
	Membership with4 = founding; with4.members.push_back({4, 4, MemberRole::Learner}); with4.next_incarnation = 5;
	std::vector<Entry> entries{{1, 1, EntryKind::NoOp, {}}, {2, 1, EntryKind::Command, "a"}, {3, 1, EntryKind::Command, "b"}, {4, 1, EntryKind::Command, "c"},
		{5, 1, EntryKind::Configuration, encode_membership(with4)}};
	auto appended = joiner.step(Receive{1, AppendRequest{1, 9, 0, 0, 0, 0, entries, 0}});
	if (auto persist = first<Persist>(appended)) { joiner.step(Persisted{persist->token}); }
	check(joiner.last_index() == 5 && joiner.committed() == 0, "the joiner holds the entries, none committed");
	auto prepared = joiner.step(InstallPrepared{60, 88, 1, 1, founding_config(1).cluster, founding_config(1).configuration, {3, 1}, founding});
	auto install = first<PersistInstall>(prepared);
	check(install && install->state.membership == std::optional<Membership>(founding) && install->state.entries.size() == 2, "the install keeps the log above 3 and takes the named membership");
	if (!install) { return; }
	check(reopens(joiner_config(4), install->state), "the joiner reopens from it");
	auto published = joiner.step(Persisted{install->token});
	if (auto activate = first<ActivateInstall>(published)) { joiner.step(InstallActivated{activate->token}); }
	check(joiner.base_index() == 3 && joiner.membership() == with4, "its membership in force is the one entry 5 names");
}


// A node whose own limits were lowered across a restart still reopens what it accepted.
void lowered_node_limits_reopen() {
	Limits wide; wide.command_bytes = 1024;
	RecoveredState state; state.configuration = founding_config(2);
	Core follower(founding_config(2), state, wide, compact); follower.step(Start{});
	auto appended = follower.step(Receive{1, AppendRequest{1, 9, 0, 0, 0, 0, {{1, 1, EntryKind::NoOp, {}}, {2, 1, EntryKind::Command, std::string(500, 'x')}}, 0}});
	check(first<Persist>(appended) && follower.last_index() == 2, "a follower accepts a 500-byte command under its node's 1 KiB limit");
	RecoveredState after; after.configuration = founding_config(2); after.hard = HardState{1, std::nullopt, 0};
	after.entries = {{1, 1, EntryKind::NoOp, {}}, {2, 1, EntryKind::Command, std::string(500, 'x')}};
	Limits narrow; narrow.command_bytes = 100;
	bool reopened = true;
	try { Core again(founding_config(2), after, narrow, compact); } catch (const std::exception&) { reopened = false; }
	check(reopened, "with its node limit lowered to 100 bytes, it still reopens its log");
}


// Every rejection in the limits and membership validators, one condition at a time.
void validators() {
	using R = MemberRole;
	using Field = std::size_t Limits::*;
	const Field fields[] = {&Limits::voters, &Limits::command_bytes, &Limits::log_bytes, &Limits::log_entries, &Limits::control_entries,
		&Limits::rpc_bytes, &Limits::rpc_entries, &Limits::reads, &Limits::uncommitted_entries, &Limits::members};
	const Limits good;
	check(!throws_invalid([&] { validate_limits(good); }) && within(good, good), "default limits are valid and within themselves");
	for (auto field : fields) {
		Limits zero = good; zero.*field = 0;
		Limits huge = good; huge.*field = ceilings.*field + 1;
		Limits more = good; more.*field = good.*field + 1;
		check(throws_invalid([&] { validate_limits(zero); }) || field == &Limits::log_bytes, "a zero limit is refused");
		check(throws_invalid([&] { validate_limits(huge); }), "a limit above its ceiling is refused");
		check(!within(more, good), "a group limit above the node's is outside it");
	}
	Limits inverted = good; inverted.control_entries = good.log_entries + 1;
	check(throws_invalid([&] { validate_limits(inverted); }), "control entries above log entries are refused");
	inverted = good; inverted.rpc_bytes = good.log_bytes + 1;
	check(throws_invalid([&] { validate_limits(inverted); }), "an RPC above the retained log is refused");

	const Membership three{{{1, 1, R::Voter}, {2, 2, R::Voter}, {3, 3, R::Voter}}, 4, 0};
	auto bad = [&](Membership m) { return throws_invalid([&] { validate_membership(m, good); }); };
	check(!bad(three), "a three-voter membership is valid");
	check(bad(Membership{{}, 1, 0}), "an empty membership is refused");
	Limits two_members = good; two_members.members = 2;
	check(throws_invalid([&] { validate_membership(three, two_members); }), "more members than the limit are refused");
	check(bad({{{2, 2, R::Voter}, {1, 1, R::Voter}}, 4, 0}), "unsorted incarnations are refused");
	check(bad({{{1, 1, R::Voter}, {4, 4, R::Voter}}, 4, 0}), "an incarnation at the counter is refused");
	check(bad({{{1, 0, R::Voter}}, 2, 0}), "a member without a node is refused");
	check(bad({{{1, 1, static_cast<R>(3)}}, 2, 0}), "an unknown role is refused");
	check(bad({{{1, 1, R::Learner}}, 2, 0}), "a membership without voters is refused");
	Limits one_voter = good; one_voter.voters = 1;
	check(throws_invalid([&] { validate_membership(three, one_voter); }), "more voters than the limit are refused");
	check(bad({{{1, 1, R::Voter}, {2, 2, R::Learner}}, 3, 2}), "a leaving member that does not vote is refused");
	Membership limited = three; limited.limits = good; limited.limits->reads = 0;
	check(bad(limited), "a membership's own invalid limits are refused");
	check(bad({{{1, 1, R::Voter}, {2, 2, R::Witness}}, 3, 0}), "1 + witness is refused");
	check(bad({{{1, 1, R::Voter}, {2, 2, R::Voter}, {3, 3, R::Voter}, {4, 4, R::Witness}}, 5, 0}), "3 + witness outside a window is refused");
	check(bad({{{1, 1, R::Voter}, {2, 2, R::Voter}, {3, 3, R::Witness}, {4, 4, R::Witness}}, 5, 0}), "2 + 2 witnesses outside a window are refused");

	auto change = [&](const Membership& next) { return throws_invalid([&] { validate_change(three, next, good); }); };
	check(change({{{1, 1, R::Voter}, {2, 2, R::Voter}, {3, 3, R::Voter}}, 3, 0}), "the incarnation counter cannot go back");
	check(change({{{1, 1, R::Voter}, {2, 2, R::Voter}}, 4, 0}) == false, "one voter removed is a single step");
	check(change({{{1, 1, R::Voter}}, 4, 0}), "two voters removed is not a single step");
	check(change({{{1, 1, R::Voter}, {2, 2, R::Voter}, {3, 9, R::Voter}}, 4, 0}), "an incarnation cannot move to another node");
	check(change({{{1, 1, R::Voter}, {2, 2, R::Voter}, {3, 3, R::Voter}, {4, 4, R::Voter}}, 5, 0}), "a new member cannot join as a voter");
	check(change({{{1, 1, R::Voter}, {2, 2, R::Voter}, {3, 3, R::Witness}}, 4, 0}), "a voter becoming a witness is not a single step");
	check(change({{{1, 1, R::Voter}, {2, 2, R::Voter}, {3, 3, R::Voter}, {4, 4, R::Learner}}, 5, 3}), "a leaving voter needs a promotion beside it");
}

// M8: each peer's appends are capped by that peer's limits only. A member that reports
// lower limits after a larger entry is in the log, or a learner added with them, holds back
// no other member; it catches up by install once a checkpoint covers the entry.
void per_peer_wire_limits() {
	Limits wide; wide.command_bytes = 2 << 20; wide.rpc_bytes = 4 << 20;
	Limits low; low.command_bytes = 512 * 1024; low.rpc_bytes = 1 << 20;
	{
		ProbeCluster c;
		for (NodeId id : {1u, 2u, 3u}) { c.add_founding(id, 3, wide); }
		c.now = 100; c.consume(1, c.core(1).step(Tick{c.now, 100})); c.run(400);
		auto& leader = c.core(1);
		check(c.leader() == 1u && c.commit_one("a"), "node 1 leads and commits");
		c.cut = {{1, 2}, {1, 3}};
		c.consume(1, leader.step(Propose{++c.request, std::string(1536 * 1024, 'x')})); c.run(100);
		c.consume(1, leader.step(PeerLimits{2, low}));  // node 2 restarts with lower limits
		c.cut.clear(); c.run(3000);
		check(c.core(3).last_index() >= 3 && leader.committed() >= 3, "a member reporting lower limits holds back no other");
		check(c.core(2).last_index() < 3 && c.commit_one(std::string(256 * 1024, 's')), "the group keeps committing while that member lags");
		c.consume(1, leader.step(LocalCheckpoint{++c.request, 9, leader.applied(), leader.term(), founding_config(1).cluster, founding_config(1).configuration})); c.run(200);
		auto& needed = c.nodes.at(1).snapshots;
		check(std::any_of(needed.begin(), needed.end(), [](const SnapshotNeeded& n) { return n.peer == 2; }), "the lagging member catches up by install once a checkpoint covers the entry");
	}
	{
		ProbeCluster c;
		for (NodeId id : {1u, 2u, 3u}) { c.add_founding(id, 3, wide); }
		c.now = 100; c.consume(1, c.core(1).step(Tick{c.now, 100})); c.run(400);
		auto& leader = c.core(1);
		check(c.leader() == 1u && c.commit_one("a"), "node 1 leads and commits");
		c.cut = {{1, 2}, {1, 3}};
		c.consume(1, leader.step(Propose{++c.request, std::string(1536 * 1024, 'x')})); c.run(100);
		c.add_joiner(4, low); c.consume(1, leader.step(PeerLimits{4, low}));
		Membership with4 = leader.membership(); with4.members.push_back({4, 4, MemberRole::Learner}); with4.next_incarnation = 5;
		c.consume(1, leader.step(ChangeMembership{++c.request, with4}));
		c.cut.clear(); c.run(3000);
		check(leader.committed() >= 4 && find_member(leader.committed_membership(), 4), "a learner added with smaller limits holds back neither the entry nor its own addition");
	}
}

// Condition 18: a node-limits report that fails validation is ignored.
void invalid_peer_limits() {
	auto c = founded();
	auto& leader = c.core(1);
	Limits empty; empty.rpc_entries = 0;
	c.consume(1, leader.step(PeerLimits{2, empty}));
	c.consume(1, leader.step(PeerLimits{3, empty}));
	check(c.commit_one("after"), "an invalid report neither empties appends nor stops commits");
}

// Condition 20 (D4): a read admitted before its leader's self-removal counts, once the
// removal is in force, only the remaining voters' acknowledgements.
void read_across_self_removal() {
	auto d = founded();
	d.commit_one("a");
	auto& leader = d.core(1);
	d.cut = {{1, 2}, {2, 1}, {1, 3}, {3, 1}};
	d.consume(1, leader.step(Read{77}));
	Membership without1 = leader.membership();
	std::erase_if(without1.members, [](const Member& x) { return x.incarnation == 1; });
	d.consume(1, leader.step(ChangeMembership{78, without1}));
	check(!votes_in(leader.membership(), 1), "the removal is in force on the leader");
	auto answered = [&] {
		for (const auto& batch : d.nodes.at(1).log) {
			for (const auto& a : batch) {
				if (auto r = std::get_if<ReadReady>(&a); r && r->request == 77) { return 1; }
				if (auto r = std::get_if<Reject>(&a); r && r->request == 77) { return 2; }
			}
		}
		return 0;
	};
	d.cut = {{1, 3}, {3, 1}};  // 2 answers; 3 does not
	d.run(300);
	check(answered() != 1, "one remaining voter's acknowledgement does not complete the read: the leader's own no longer counts");
	d.cut.clear(); d.run(2000);
	check(answered() != 0, "the read completes, or is refused, once the remaining voters answer");
}

// B28 on Cores: a leader that is its group's only voter leaves while a learner is promoted
// beside it (D3), commits its removal and hands off (D4); the target, then the only voter, wins
// at once on TimeoutNow (quorum 1), so that admission funds the ballot, the no-op and the commit.
void lone_voter_handoff_cores() {
	ProbeCluster c;
	c.add_founding(1, 1); c.add_joiner(2);
	c.run(400);
	check(c.leader() == 1u && c.commit_one("before"), "the lone voter leads and commits");
	Membership learner = c.core(1).membership();
	learner.members.push_back({2, 2, MemberRole::Learner}); learner.next_incarnation = 3;
	check(c.change(1, learner), "the lone voter adds learner 2");
	c.run(300);
	Membership promoted = learner;
	for (auto& x : promoted.members) { if (x.incarnation == 2) { x.role = MemberRole::Voter; } }
	promoted.leaving = 1;
	const Term term = c.core(1).term();
	check(c.change(1, promoted), "the lone voter promotes 2 beside itself, leaving");
	c.run(1000);
	const Membership alone{{{2, 2, MemberRole::Voter}}, 3, 0};
	check(c.leader() == 2u && c.core(2).term() == term + 1 && c.core(2).membership() == alone, "2, the only voter, wins by the handoff's TimeoutNow");
	// D4 (docs/mechanisms/lazy-noop.md): 2's commit lagged the removal it held, so its election
	// appends the NoOp, which commits the removal; deferred, a read would answer below it.
	check(c.core(2).term_at(c.core(2).last_index()) == term + 1 && !c.core(2).noop_deferred() && c.core(2).committed() == c.core(2).last_index(),
		"2, elected with commit below last, appends its NoOp in the new term and commits it");
	check(c.commit_one("after"), "the new leader commits");
	const auto received = plan_event(Receive{1, TimeoutNow{term, 1, 1}}, false), timer = plan_event(Tick{}, false);
	bool same = received.count == 3 && timer.count == 3;
	for (std::size_t i = 0; same && i < 3; ++i) { same = received.appends[i].kind == timer.appends[i].kind && received.appends[i].encoded_bytes == timer.appends[i].encoded_bytes; }
	check(same, "a received TimeoutNow plans what a campaigning Tick does: ballot, no-op, commit");
}

// Workers, one per node, on PosixIO under .scratch/ with synchronous appends; messages go
// through one FIFO. A Persist the Worker's admission did not fund fences it.
class WorkerGroup {
public:
	struct Node {
		std::unique_ptr<kronuz::journal::PosixIO> io;
		std::unique_ptr<Worker> worker;  // after io: destroyed first
		std::vector<Entry> committed;
		std::set<RequestId> rejected, placed;
		std::string fenced;
	};
	std::filesystem::path root;
	std::map<NodeId, Node> nodes;
	std::deque<ProbeEnvelope> wire;
	std::uint64_t now = 0;
	RequestId request = 5000;

	explicit WorkerGroup(const std::string& name) : root(std::filesystem::current_path() / ".scratch" / (name + "-" + std::to_string(::getpid()))) {
		std::filesystem::create_directories(root); ::chmod(root.c_str(), 0700);
	}
	~WorkerGroup() {
		for (auto& [id, n] : nodes) {
			n.worker->close();
			for (unsigned turn = 0; turn < 1000 && !n.worker->drained(); ++turn) { n.worker->run_one({now, delay(id)}); }
			n.worker.reset(); n.io.reset();
		}
		std::error_code ignored; std::filesystem::remove_all(root, ignored);
	}
	static std::uint64_t delay(NodeId id) { return 100 + 20 * id; }
	Worker& worker(NodeId id) { return *nodes.at(id).worker; }
	// A founding member when `voters` names it, else a joiner (D5).
	void add(NodeId id, std::vector<NodeId> voters) {
		auto path = root / std::to_string(id);
		std::filesystem::create_directories(path); ::chmod(path.c_str(), 0700);
		auto& n = nodes[id];
		n.io = std::make_unique<kronuz::journal::PosixIO>(path, kronuz::journal::PosixIOOptions{kronuz::journal::FlushMode::plain});
		FixedConfiguration config; config.cluster[0] = 'W'; config.configuration[0] = 'G'; config.local = id; config.voters = std::move(voters);
		Limits limits; limits.command_bytes = 1024; limits.rpc_bytes = 2048; limits.log_bytes = 4096; limits.log_entries = 32; limits.control_entries = 4; limits.rpc_entries = 4;
		n.worker = std::make_unique<Worker>(*n.io, config, kronuz::journal::AdmissionLimits{{256 * 1024, 512}, {16 * 1024, 3}, {64 * 1024, 4}, 8, 3}, limits, compact);
		Identity identity{}; identity[0] = 'W'; identity[1] = static_cast<char>('0' + id);
		n.worker->create(identity);
		for (unsigned turn = 0; turn < 100 && !n.worker->ready() && !n.worker->fenced(); ++turn) { n.worker->run_one({now, delay(id)}); }
		n.worker->try_submit(Start{});
		drain(id);
	}
	bool drain(NodeId id) {
		auto& n = nodes.at(id);
		auto actions = n.worker->take_actions();
		for (auto& action : actions) {
			if (auto send = std::get_if<Send>(&action)) { wire.push_back({id, send->peer, std::move(send->message)}); }
			else if (auto committed = std::get_if<Committed>(&action)) {
				n.committed.insert(n.committed.end(), committed->entries.begin(), committed->entries.end());
				n.worker->applied(Applied{committed->entries.back().index});
			}
			else if (auto reject = std::get_if<Reject>(&action)) { n.rejected.insert(reject->request); }
			else if (auto placed = std::get_if<ProposalPlaced>(&action)) { n.placed.insert(placed->request); }
			else if (auto fenced = std::get_if<Fenced>(&action)) { n.fenced = fenced->reason; }
		}
		return !actions.empty();
	}
	// Runs the Worker until it waits: each idle turn admits a Tick.
	void turn(NodeId id) {
		auto& w = worker(id);
		for (unsigned i = 0; i < 64 && !w.fenced(); ++i) {
			const auto result = w.run_one({now, delay(id)});
			const bool acted = drain(id);
			if (result == TurnResult::Idle || result == TurnResult::Fenced || (result == TurnResult::Blocked && !acted)) { break; }
		}
		drain(id);
	}
	void deliver() {
		for (std::size_t bound = 0; !wire.empty() && bound < 10000; ++bound) {
			auto envelope = std::move(wire.front()); wire.pop_front();
			auto found = nodes.find(envelope.to);
			if (found == nodes.end() || found->second.worker->fenced()) { continue; }
			for (unsigned attempt = 0; attempt < 8; ++attempt) {
				const auto result = found->second.worker->try_submit(Receive{envelope.from, envelope.message});
				if (result != SubmitResult::Busy && result != SubmitResult::Pressure) { break; }
				turn(envelope.to);
			}
			turn(envelope.to);
		}
	}
	// Advances 5 ms at a time until `done`, at most `ms`; true once done.
	bool run(std::uint64_t ms, const std::function<bool()>& done) {
		for (std::uint64_t t = 0; t < ms; t += 5) {
			now += 5;
			for (auto& [id, n] : nodes) { turn(id); }
			deliver();
			if (done()) { return true; }
		}
		return false;
	}
	bool holds(NodeId id, const std::string& command) const {
		const auto& c = nodes.at(id).committed;
		return std::any_of(c.begin(), c.end(), [&](const Entry& e) { return e.kind == EntryKind::Command && e.payload == command; });
	}
	// Proposes on `id`, again after each rejection, until it commits there.
	bool commit(NodeId id, const std::string& command, std::uint64_t ms = 2000) {
		RequestId pending = 0;
		return run(ms, [&] {
			if (holds(id, command)) { return true; }
			if (!pending || nodes.at(id).rejected.contains(pending)) {
				const auto proposal = ++request;
				pending = worker(id).try_submit(Propose{proposal, command}) == SubmitResult::Accepted ? proposal : 0;
			}
			return false;
		});
	}
	// Changes the membership on `id`, again after each rejection, until its entry is placed.
	bool change(NodeId id, const Membership& next, std::uint64_t ms = 2000) {
		RequestId pending = 0;
		return run(ms, [&] {
			if (pending && nodes.at(id).placed.contains(pending)) { return true; }
			if (!pending || nodes.at(id).rejected.contains(pending)) {
				const auto proposal = ++request;
				pending = worker(id).try_submit(ChangeMembership{proposal, next}) == SubmitResult::Accepted ? proposal : 0;
			}
			return false;
		});
	}
};

// docs/mechanisms/lazy-noop.md under the admission audit: a lone voter recovered with commit
// below last (a crash before its commit was durable) appends the NoOp at election, so its Tick
// funds ballot, NoOp and commit; a lazy one's AppendNoOp funds the NoOp and its commit.
void lazy_noop_admission() {
	ProbeCluster c;
	RecoveredState below; below.configuration = founding_config(1, 1);
	below.hard = HardState{1, 1, 0};
	below.entries = {{1, 1, EntryKind::NoOp, {}}, {2, 1, EntryKind::Command, "a"}};
	c.add(1, founding_config(1, 1), std::move(below));
	c.run(400);
	check(c.leader() == 1u && c.core(1).term() == 2 && !c.core(1).noop_deferred() && c.core(1).committed() == 3 && c.core(1).term_at(3) == 2,
		"commit below last: the election appends the NoOp at 3, which commits a");
	ProbeCluster lazy;
	lazy.add_founding(1, 1);
	lazy.run(400);
	check(lazy.leader() == 1u && lazy.core(1).noop_deferred() && lazy.core(1).last_index() == 0, "a created lone voter leads lazy");
	lazy.admit(1, AppendNoOp{7});
	check(!lazy.core(1).noop_deferred() && lazy.core(1).committed() == 1, "its AppendNoOp places and commits the NoOp");
}

// B28 on Workers (Xapiand's cluster_server_root_leave_early): the lone-voter handoff above. The
// target's win appends its no-op and commit at once; unfunded, the first fences it ('persistence
// lacks preowned reservation') and its group never commits again.
void lone_voter_handoff_workers() {
	WorkerGroup g("membership-lone-handoff");
	g.add(1, {1}); g.add(2, {});
	auto& one = g.worker(1); auto& two = g.worker(2);
	check(g.run(2000, [&] { return one.role() == Role::Leader; }), "the lone voter's Worker elects itself");
	check(g.commit(1, "before"), "the lone voter commits");
	Membership learner = *one.membership();
	learner.members.push_back({2, 2, MemberRole::Learner}); learner.next_incarnation = 3;
	check(g.change(1, learner), "the lone voter adds learner 2");
	check(g.run(2000, [&] { return two.membership() == learner && two.committed() == one.committed(); }), "learner 2 holds its membership and the commit");
	Membership promoted = learner;
	for (auto& x : promoted.members) { if (x.incarnation == 2) { x.role = MemberRole::Voter; } }
	promoted.leaving = 1;
	const Term term = one.term();
	check(g.change(1, promoted), "the lone voter promotes 2 beside itself, leaving");
	const Membership alone{{{2, 2, MemberRole::Voter}}, 3, 0};
	g.run(3000, [&] { return two.fenced() || (two.role() == Role::Leader && two.committed() == two.last_index()); });
	const auto fenced = "the target is not fenced (" + g.nodes.at(2).fenced + ")";
	check(!two.fenced(), fenced.c_str());
	check(two.role() == Role::Leader && two.term() == term + 1 && two.membership() == alone, "2, the only voter, wins by the handoff's TimeoutNow and commits its term's no-op");
	check(g.commit(2, "after"), "the new leader commits a command");
	const auto& log = g.nodes.at(2).committed;
	auto before = std::find_if(log.begin(), log.end(), [](const Entry& e) { return e.kind == EntryKind::Command && e.payload == "before"; });
	auto after = std::find_if(log.begin(), log.end(), [](const Entry& e) { return e.kind == EntryKind::Command && e.payload == "after"; });
	check(before != log.end() && after != log.end() && before < after && after->term == term + 1, "2 applies \"before\", then \"after\" in its own term");
	check(!one.fenced(), "the leaving leader is not fenced");
}

// Bounds past the fuzzer's input length, and the empty storage batch it never built.
template <class F> bool corrupt(F&& f, std::string_view what) {
	try { f(); return false; } catch (const kronuz::journal::Corruption& error) { return std::string_view(error.what()).find(what) != std::string_view::npos; }
}
void decoder_bounds() {
	using kronuz::journal::put32; using kronuz::journal::put64;
	Limits small; small.command_bytes = 100; small.rpc_bytes = 150;
	check(corrupt([&] { transport::decode(std::string(transport::control_frame_bound(small) + 1, 'D'), small); }, "invalid control frame"),
		"a control frame above its bound is refused");
	AppendRequest two{7, 11, 9, 6, 8, 13, {{10, 7, EntryKind::Command, std::string(100, 'a')}, {11, 7, EntryKind::Command, std::string(100, 'b')}}, 9};
	check(corrupt([&] { transport::decode(transport::encode(two), small); }, "invalid control entry"), "control payloads above the RPC bound are refused");
	const auto c = founding_config(1);
	SnapshotPolicy policy{c.cluster, c.configuration, 7, 1 << 20};
	check(corrupt([&] { decode_snapshot("RFTSNP02" + std::string(maximum_snapshot_descriptor_bytes, '\0'), policy); }, "framing"),
		"a snapshot descriptor above its bound is refused");
	check(corrupt([&] { Recovery recovery(c); recovery.replay(1, std::string(8192, '\0')); }, "invalid consensus initialization"),
		"an initialization record above its bound is refused");
	auto replay = [&](const std::string& batch) { Recovery recovery(c); recovery.replay(1, encode_initialization(c)); recovery.replay(2, batch); };
	std::string empty; put64(empty, storage_detail::batch_magic); empty.append(2, '\0');
	check(corrupt([&] { replay(empty); }, "empty consensus storage operation"), "a storage batch with neither part is refused");
	// Four entries at the command ceiling fill the RPC ceiling; a fifth byte exceeds it.
	std::string full; put64(full, storage_detail::batch_magic); full.push_back(0); full.push_back(1); put64(full, 1); put32(full, 5);
	for (std::uint64_t i = 1; i <= 5; ++i) {
		const auto size = i < 5 ? ceilings.command_bytes : 1;
		put64(full, i); put64(full, 1); full.push_back(0); put32(full, static_cast<std::uint32_t>(size)); full.append(size, 'x');
	}
	check(corrupt([&] { replay(full); }, "storage payload exceeds bound"), "storage payloads above the RPC ceiling are refused");
}

// Founding voter 4 of five checkpointed while voter 5 was demoted; 5 is promoted back, so the
// group's membership is the founding one again and the leader's image for voter 4 names none.
// A non-retaining install leaves both memberships the fixed voters, in memory and on reopen.
void install_back_to_founding() {
	const auto c = founding_config(4, 5);
	const Membership founding = fixed_membership(c);
	Membership demoted = founding;
	for (auto& member : demoted.members) { if (member.incarnation == 5) { member.role = MemberRole::Learner; } }
	{
		RecoveredState leader_state; leader_state.configuration = founding_config(1, 5); leader_state.hard = {2, std::nullopt, 20};
		leader_state.base_index = 20; leader_state.base_term = 2; leader_state.applied_index = 20;
		Core leader(founding_config(1, 5), std::move(leader_state), {}, compact);
		check(!leader.snapshot_membership(4).has_value(), "install back: a founding-based leader's image for voter 4 names no membership");
	}
	RecoveredState state; state.configuration = c; state.hard = {1, std::nullopt, 10};
	state.base_index = 10; state.base_term = 1; state.applied_index = 10; state.membership = demoted;
	Core core(c, state, {}, compact); core.step(Start{});
	check(core.committed() == 10 && core.committed_membership() == demoted && core.membership() == demoted, "install back: voter 4 opens at 10 with 5 demoted");
	auto prepared = core.step(InstallPrepared{50, 77, 1, 2, c.cluster, c.configuration, {20, 2}, std::nullopt});
	auto install = first<PersistInstall>(prepared);
	check(install != nullptr, "install back: the install is admitted");
	if (!install) { return; }
	check(!install->state.membership.has_value(), "install back: the install persists no membership");
	auto published = core.step(Persisted{install->token});
	if (auto activate = first<ActivateInstall>(published)) { core.step(InstallActivated{activate->token}); }
	check(core.committed() == 20, "install back: committed 20 after the install");
	check(core.committed_membership() == founding, "install back: the committed membership is the founding one, not the checkpointed one");
	check(core.membership() == founding, "install back: the latest membership is the founding one");
	Core reopened(c, install->state, {}, compact);
	check(reopened.committed() == 20 && reopened.committed_membership() == core.committed_membership() && reopened.membership() == core.membership(),
		"install back: a reopen from the install agrees with the installed node at commit 20");
}

}  // namespace

int main() {
	try {
		promotion_window(false);
		promotion_window(true);
		joiner_install_and_checkpoint();
		limits_and_reopen();
		removal();
		direct_voter_refused();
		witness_bound();
		single_server_change();
		disk_lost_rejoin();
		witness_at_limit();
		witness_replaced_while_lagging();
		witness_stays_witness();
		unequal_node_limits();
		founding_limits();
		joiner_retained_install();
		lowered_node_limits_reopen();
		validators();
		decoder_bounds();
		per_peer_wire_limits();
		invalid_peer_limits();
		read_across_self_removal();
		lone_voter_handoff_cores();
		lone_voter_handoff_workers();
		lazy_noop_admission();
		install_back_to_founding();
		// The audit reached each row's longest chain: a quorum-1 win's three Persists.
		for (const auto& [row, most] : admission_continuations) { std::printf("admission %s: at most %zu Persists\n", row.c_str(), most); }
		check(admission_continuations["Tick"] == 3 && admission_continuations["TimeoutNow"] == 3, "the audit funds a quorum-1 win by Tick and by TimeoutNow: ballot, no-op, commit");
		check(admission_continuations["AppendNoOp"] == 2, "the audit funds a lazy leader's AppendNoOp: the NoOp and its commit");
		check(admission_continuations["ChangeMembership"] == 2 && admission_continuations["VoteResponse"] >= 1 && admission_continuations["AppendRequest"] == 1 && admission_continuations["AppendResponse"] == 1,
			"the audit funds a lone voter's change and its commit, a won vote's no-op, an append, and an acknowledged commit");
	} catch (const std::exception& error) {
		check(false, error.what());
	}
	std::printf("%d membership checks, %d failures\n", checks, failures);
	return failures ? 1 : 0;
}
