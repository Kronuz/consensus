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

// The lazy NoOp on Cores (docs/mechanisms/lazy-noop.md): one case per path that appends or
// skips a leader's NoOp, checking the log, the batches and the answers as values.
//   usage: lazy_noop_test [case]
#include "consensus/admission.h"
#include "consensus/core.h"
#include "consensus/storage.h"

#include <algorithm>
#include <cstdio>
#include <deque>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

using namespace kronuz::consensus;

namespace {

constexpr Timing compact{20, 40, 100, 200, 60000};
constexpr Timing resting{20, 40, 100, 200, 60000, true};  // compact, with quiescence
constexpr auto never = std::numeric_limits<std::uint64_t>::max();
int failures = 0;
void check(bool value, std::string_view what) {
	if (!value) { ++failures; std::printf("FAIL %.*s\n", int(what.size()), what.data()); }
}

FixedConfiguration config(NodeId local, std::vector<NodeId> voters) {
	FixedConfiguration c; c.cluster[0] = 'L'; c.configuration[0] = 'Z'; c.local = local; c.voters = std::move(voters);
	return c;
}

// One replica: its Core, its durable records (the founding record at sequence 1, then each
// batch), and its last checkpoint. Persists complete at once unless `crash_next_persist`.
struct Node {
	FixedConfiguration fixed;
	Limits limits;
	RetainedStatePolicy retained;
	Timing timing;
	std::unique_ptr<Core> core;
	std::vector<std::string> journal;
	std::optional<RecoveredState> checkpoint;
	std::uint64_t covered = 0;  // the storage sequence the checkpoint covers
	std::vector<Actions> log;  // every step's actions
	std::vector<StorageBatch> batches;  // every batch persisted
	std::map<RequestId, Index> ready, placed;
	std::map<RequestId, RejectReason> rejected;
	std::vector<RoleChanged> roles;
	std::deque<std::pair<NodeId, Message>> outbox;
	bool crash_next_persist = false;
	std::uint64_t now = 0;
	Token nonce = 7;
	Node(NodeId local, std::vector<NodeId> voters, Timing timing = compact) : fixed(config(local, std::move(voters))), timing(timing) {
		RecoveredState state; state.configuration = fixed;
		if (fixed.voters.empty()) { state.membership = Membership{}; journal.push_back(encode_join(fixed)); }
		else { journal.push_back(encode_initialization(fixed)); }
		core = std::make_unique<Core>(fixed, std::move(state), limits, timing, Flow{}, retained);
	}
	void step(Event event) { consume(core->step(std::move(event))); }
	void consume(Actions actions) {
		log.push_back(actions);
		for (auto& action : actions) {
			if (auto p = std::get_if<Persist>(&action)) {
				if (std::exchange(crash_next_persist, false)) { continue; }  // the power cut: never durable
				journal.push_back(encode_storage_batch(p->batch)); batches.push_back(p->batch);
				step(Persisted{p->token});
			} else if (auto c = std::get_if<Committed>(&action)) {
				step(Applied{c->entries.back().index});
			} else if (auto pc = std::get_if<PersistCheckpoint>(&action)) {
				checkpoint = pc->state; covered = journal.size();
				step(Persisted{pc->token});
			} else if (auto r = std::get_if<ReadReady>(&action)) { ready[r->request] = r->index; }
			else if (auto r = std::get_if<ProposalPlaced>(&action)) { placed[r->request] = r->index; }
			else if (auto r = std::get_if<Reject>(&action)) { rejected[r->request] = r->reason; }
			else if (auto r = std::get_if<RoleChanged>(&action)) { roles.push_back(*r); }
			else if (auto s = std::get_if<Send>(&action)) { outbox.emplace_back(s->peer, s->message); }
			else if (auto f = std::get_if<Fenced>(&action)) { check(false, "fenced: " + f->reason); }
		}
	}
	void start() { step(Tick{now, timing.election_min}); step(Start{nonce}); }
	void tick(std::uint64_t dt = 10) { now += dt; step(Tick{now, timing.election_min}); }
	// A new process: a Core from the checkpoint and the records after it.
	void restart() {
		Recovery recovery(fixed);
		std::size_t from = 0;
		if (checkpoint) { recovery.restore(*checkpoint, covered); from = covered; }
		for (std::size_t i = from; i < journal.size(); ++i) { recovery.replay(i + 1, journal[i]); }
		core = std::make_unique<Core>(fixed, recovery.finish(journal.size()), limits, timing, Flow{}, retained);
		outbox.clear(); ++nonce;
	}
	// A checkpoint at the applied index, as the Worker publishes one.
	void checkpoint_now() {
		step(LocalCheckpoint{900, 1, core->applied(), *core->term_at(core->applied()), fixed.cluster, fixed.configuration, core->epoch()});
	}
	Entry last_entry() const {
		for (auto b = batches.rbegin(); b != batches.rend(); ++b) { if (b->log && !b->log->entries.empty()) { return b->log->entries.back(); } }
		return {};
	}
	// The log mutations persisted, in order.
	std::vector<LogMutation> log_batches() const {
		std::vector<LogMutation> out;
		for (const auto& b : batches) { if (b.log) { out.push_back(*b.log); } }
		return out;
	}
	bool persists_log_since(std::size_t batch) const {
		for (std::size_t i = batch; i < batches.size(); ++i) { if (batches[i].log) { return true; } }
		return false;
	}
	// Runs to a lone voter's election: due at once after Start.
	void elect() { start(); tick(); }
	// One entry per storage batch (a valid retained policy), from the next restart on.
	void one_per_batch() { limits.rpc_entries = 1; retained.batch_entries = 1; }
};

Membership with_learner(const Membership& m, NodeId learner) {
	Membership next = m;
	next.members.push_back({learner, learner, MemberRole::Learner}); next.next_incarnation = learner + 1;
	return next;
}

// Row 1, 8: a lone voter recovered at a checkpoint elects itself persisting only its ballot,
// leads at once, and serves reads at its commit index, its base; its closed state holds with
// base == applied. The Tick's admission plan still funds ballot, NoOp and commit.
void election() {
	Node n(1, {1});
	n.elect();
	n.step(Propose{1, "a"}); n.step(Propose{2, "b"});
	n.checkpoint_now();
	check(n.core->base_index() == 3 && n.core->applied() == 3, "the checkpoint covers the NoOp, a and b");
	const Term before = n.core->term();
	n.restart(); n.batches.clear();
	n.elect();
	check(n.core->role() == Role::Leader && n.core->term() == before + 1, "the lone voter leads the next term");
	check(n.batches.size() == 1 && n.batches[0].hard && !n.batches[0].log && n.batches[0].hard->term == before + 1 && n.batches[0].hard->voted_for == 1u,
		"the election persists one batch: the ballot, no log");
	check(n.core->noop_deferred() && n.core->last_index() == 3, "the NoOp is deferred: the log ends at the base");
	check(n.roles.size() >= 2 && n.roles.back().role == Role::Leader && n.roles.back().term == before + 1, "RoleChanged names the leader at once");
	n.step(Read{10});
	check(n.ready.contains(10) && n.ready[10] == 3, "a read is served at the commit index, the base");
	check(!n.persists_log_since(1) && n.core->noop_deferred(), "the read appends nothing");
	auto closed = n.core->closed_state();
	check(closed && closed->hard.term == before + 1 && closed->hard.voted_for == 1u && closed->last == LogBoundary{3, before} &&
		n.core->base_index() == n.core->applied(), "the closed state holds, base == applied, with the ballot's hard state");
	const auto plan = plan_event(Tick{}, false);
	check(plan.count == 3 && plan.appends[1].encoded_bytes == storage_batch_size(false, true, 1), "a campaigning Tick still reserves ballot, NoOp and commit");
}

// Row 5: the first proposal places the NoOp ahead of it in one batch; the commit follows.
void first_write() {
	Node n(1, {1});
	n.elect();
	check(n.core->noop_deferred() && n.core->last_index() == 0, "a created lone voter leads lazy");
	const auto at = n.batches.size();
	n.step(Propose{1, "a"});
	check(n.batches.size() >= at + 1 && n.batches[at].log && n.batches[at].log->entries.size() == 2, "one batch carries the NoOp and the command");
	if (n.batches.size() >= at + 1 && n.batches[at].log && n.batches[at].log->entries.size() == 2) {
		const auto& e = n.batches[at].log->entries;
		check(e[0].kind == EntryKind::NoOp && e[0].index == 1 && e[0].term == n.core->term() && e[1].kind == EntryKind::Command && e[1].index == 2 && e[1].payload == "a",
			"the NoOp at 1, then a at 2, in the leader's term");
	}
	check(n.placed[1] == 2 && n.core->committed() == 2 && !n.core->noop_deferred(), "a is placed at 2 and commits; the NoOp is no longer deferred");
	n.step(Propose{2, "b"});
	check(n.last_entry().kind == EntryKind::Command && n.last_entry().index == 3 && n.placed[2] == 3, "the next write carries no NoOp");
	n.step(Read{3});
	check(n.ready[3] == 3, "a read after the writes is at their commit");
	// The staged batch's entry cap counts the deferred NoOp.
	Node m(1, {1});
	m.elect();
	check(m.core->takes(1), "a lazy leader takes a proposal");
}

// Row 2, 10: three voters append the NoOp at election, as before; a lone voter that hears a
// higher term while lazy steps down and is no longer lazy.
void several_voters() {
	std::map<NodeId, std::unique_ptr<Node>> nodes;
	for (NodeId id = 1; id <= 3; ++id) { nodes[id] = std::make_unique<Node>(id, std::vector<NodeId>{1, 2, 3}); nodes[id]->start(); }
	auto pump = [&] {
		for (bool moved = true; moved;) {
			moved = false;
			for (auto& [id, n] : nodes) {
				while (!n->outbox.empty()) {
					auto [to, message] = std::move(n->outbox.front()); n->outbox.pop_front(); moved = true;
					auto& d = *nodes.at(to); d.now = n->now; d.step(Tick{d.now, compact.election_min + 20 * to}); d.step(Receive{id, std::move(message)});
				}
			}
		}
	};
	for (int i = 0; i < 40 && nodes[1]->core->role() != Role::Leader; ++i) { nodes[1]->tick(10); pump(); }
	auto& leader = *nodes[1];
	check(leader.core->role() == Role::Leader, "node 1 wins");
	check(!leader.core->noop_deferred() && leader.core->last_index() == 1 && leader.last_entry().kind == EntryKind::NoOp && leader.last_entry().term == leader.core->term(),
		"several voters: the NoOp at election, in the term");
	Node lone(1, {1});
	lone.elect();
	check(lone.core->noop_deferred(), "a lone voter is lazy");
	lone.step(Receive{2, AppendRequest{lone.core->term() + 1, 1, 0, 0, 0, 0, {}, 0}});
	check(lone.core->role() == Role::Follower && !lone.core->noop_deferred(), "stepping down clears the deferred NoOp");
}

// Row 4: a crash after a lazy leader's first batch is durable, before its commit is: recovery
// finds commit < last, so the next election appends the NoOp, which commits the entry.
void crash_commit_below_last() {
	Node n(1, {1});
	n.elect();
	const auto term = n.core->term();
	// The batch [NoOp, a] becomes durable; the commit batch that follows is cut.
	Actions placed = n.core->step(Propose{2, "a"});  // its Persist is taken by hand
	const Persist* batch = nullptr;
	for (const auto& a : placed) { if (auto p = std::get_if<Persist>(&a)) { batch = p; } }
	check(batch && batch->batch.log && batch->batch.log->entries.size() == 2, "the lazy leader's first batch holds the NoOp and a");
	if (!batch) { return; }
	n.journal.push_back(encode_storage_batch(batch->batch));
	n.crash_next_persist = true;
	n.consume(n.core->step(Persisted{batch->token}));  // its commit batch is cut
	n.restart(); n.batches.clear();
	check(n.core->committed() == 0 && n.core->last_index() == 2, "recovered with commit 0 below last 2");
	n.elect();
	check(n.core->role() == Role::Leader && n.core->term() == term + 1 && !n.core->noop_deferred(), "the election does not defer: commit < last");
	check(n.batches.size() >= 2 && n.batches[1].log && n.batches[1].log->entries.size() == 1 && n.batches[1].log->entries[0].kind == EntryKind::NoOp &&
		n.batches[1].log->entries[0].index == 3 && n.batches[1].log->entries[0].term == term + 1, "the NoOp is appended at election, at 3 in the new term");
	check(n.core->committed() == 3, "and commits a with it");
	n.step(Read{9});
	check(n.ready[9] == 3, "a read is at the NoOp's commit");
}

// Row 6: ChangeMembership on a lazy leader appends the NoOp and answers NotReady; once the
// NoOp commits, the same change passes. Its admission funds the NoOp.
void change_membership() {
	Node n(1, {1});
	n.elect();
	const auto next = with_learner(n.core->membership(), 2);
	const auto at = n.batches.size();
	n.step(ChangeMembership{5, next});
	check(n.rejected.contains(5) && n.rejected[5] == RejectReason::NotReady, "the change answers NotReady");
	check(n.batches.size() > at && n.batches[at].log && n.batches[at].log->entries.size() == 1 && n.batches[at].log->entries[0].kind == EntryKind::NoOp,
		"and the NoOp is appended first, alone");
	check(storage_batch_size(n.batches[at]) <= plan_event(ChangeMembership{5, next}, false).appends[0].encoded_bytes, "within the change's admission");
	check(!n.core->noop_deferred() && n.core->committed() == 1, "the NoOp commits");
	n.step(ChangeMembership{6, next});
	check(!n.rejected.contains(6) && n.placed.contains(6) && n.placed[6] == 2 && n.core->membership() == next, "the change then passes, at 2");
}

// Row 7: the host's request appends the deferred NoOp and places it; Current once the term
// has its entry; NotLeader on a follower.
void host_request() {
	Node n(1, {1});
	n.elect();
	const auto term = n.core->term();
	n.step(AppendNoOp{3});
	check(n.placed.contains(3) && n.placed[3] == 1, "the NoOp is placed at 1");
	check(n.last_entry().kind == EntryKind::NoOp && n.last_entry().term == term && n.core->committed() == 1 && !n.core->noop_deferred(), "it is durable and committed in the term");
	n.step(AppendNoOp{4});
	check(n.rejected.contains(4) && n.rejected[4] == RejectReason::Current, "Current once the term has its entry");
	const auto plan = plan_event(AppendNoOp{4}, false);
	check(plan.count == 2 && plan.appends[0].encoded_bytes == storage_batch_size(false, true, 1) && plan.appends[1].encoded_bytes == storage_batch_size(true, false),
		"its admission: the NoOp, then the commit");
	Node f(2, {1, 2});
	f.start();
	f.step(AppendNoOp{5});
	check(f.rejected[5] == RejectReason::NotLeader, "a follower answers NotLeader");
}

// Row 8: a learner's read, forwarded to a lazy leader, completes at the leader's commit.
void learner_read() {
	Node leader(1, {1}), learner(2, {});
	leader.elect();
	learner.start();
	auto pump = [&] {
		for (bool moved = true; moved;) {
			moved = false;
			for (auto* from : {&leader, &learner}) {
				auto& to = from == &leader ? learner : leader;
				while (!from->outbox.empty()) {
					auto [peer, message] = std::move(from->outbox.front()); from->outbox.pop_front(); moved = true;
					to.now = from->now; to.step(Tick{to.now, compact.election_min}); to.step(Receive{from->fixed.local, std::move(message)});
				}
			}
		}
	};
	const auto next = with_learner(leader.core->membership(), 2);
	leader.step(ChangeMembership{1, next}); leader.step(ChangeMembership{2, next});
	for (int i = 0; i < 20; ++i) { leader.tick(); learner.tick(); pump(); }
	check(learner.core->committed() == 2 && learner.core->leader() == 1, "the learner follows, at the change's commit");
	// A new process: the lone voter elects itself lazy over its learner.
	leader.restart(); leader.batches.clear();
	leader.elect();
	for (int i = 0; i < 20; ++i) { leader.tick(); learner.tick(); pump(); }
	check(leader.core->role() == Role::Leader && leader.core->noop_deferred() && leader.core->committed() == 2, "the leader is lazy at commit 2");
	check(learner.core->leader() == 1 && learner.core->term() == leader.core->term(), "the learner follows the new term");
	learner.step(Read{40});
	for (int i = 0; i < 20 && !learner.ready.contains(40); ++i) { leader.tick(); learner.tick(); pump(); }
	check(learner.ready.contains(40) && learner.ready[40] == 2, "the learner's read completes at the leader's commit");
	check(leader.core->noop_deferred() && !leader.persists_log_since(0), "the read leaves the NoOp deferred");
}

// Replicas on one clock that tick only at their deadlines (Core::next_deadline), as a host's
// timer fires: `wakes` counts those ticks, `frames` the messages delivered, `dropped` those `drop` lost.
struct Cluster {
	Timing timing;
	std::vector<std::unique_ptr<Node>> nodes;
	std::uint64_t now = 0;
	std::size_t wakes = 0, frames = 0, dropped = 0;
	std::map<NodeId, std::size_t> woke;
	std::function<bool(NodeId to)> drop;
	Node& add(NodeId id, std::vector<NodeId> voters) {
		nodes.push_back(std::make_unique<Node>(id, std::move(voters), timing)); nodes.back()->now = now;
		return *nodes.back();
	}
	Node& node(NodeId id) {
		for (auto& n : nodes) { if (n->fixed.local == id) { return *n; } }
		throw std::out_of_range("no such node");
	}
	void step(Node& n, Event event) { n.now = now; n.step(Tick{now, timing.election_min}); n.step(std::move(event)); pump(); }
	void pump() {
		for (bool moved = true; moved;) {
			moved = false;
			for (auto& from : nodes) {
				while (!from->outbox.empty()) {
					auto [peer, message] = std::move(from->outbox.front()); from->outbox.pop_front(); moved = true;
					if (drop && drop(peer)) { ++dropped; continue; }
					auto& to = node(peer); ++frames;
					to.now = now; to.step(Tick{now, timing.election_min}); to.step(Receive{from->fixed.local, std::move(message)});
				}
			}
		}
	}
	void run(std::uint64_t window) {
		const auto end = now + window;
		for (std::size_t turns = 0;; ++turns) {
			auto next = never;
			for (auto& n : nodes) { next = std::min(next, n->core->next_deadline()); }
			if (next > end) { break; }
			if (turns == 10'000'000) { check(false, "the deadlines never pass the window"); break; }
			now = std::max(now, next);
			for (auto& n : nodes) {
				if (n->core->next_deadline() > now) { continue; }
				++wakes; ++woke[n->fixed.local]; n->now = now; n->step(Tick{now, timing.election_min});
			}
			pump();
		}
		now = end;
	}
	void reset() { wakes = frames = dropped = 0; woke.clear(); }
	bool rest() { for (auto& n : nodes) { if (!n->core->resting() || n->core->next_deadline() != never) { return false; } } return true; }
	bool unarmed() { for (auto& n : nodes) { if (n->core->next_deadline() != never) { return false; } } return true; }
	// Each replica's rest and next deadline, for a failure's message.
	std::string state() {
		std::string out;
		for (auto& n : nodes) {
			const auto at = n->core->next_deadline();
			out += " " + std::to_string(n->fixed.local) + (n->core->resting() ? ":rest" : ":awake") + "@" + (at == never ? "never" : std::to_string(at));
		}
		return out + " (now " + std::to_string(now) + ")";
	}
};

// A lone voter 1 adds learner 2 (the NoOp at 1, the change at 2) and both settle; then a new
// process of the voter elects itself lazy over the learner at commit 2, and the round settles.
Cluster lazy_over_learner(Timing timing) {
	Cluster c{timing};
	auto& leader = c.add(1, {1}); auto& learner = c.add(2, {});
	leader.start(); learner.start(); c.run(timing.election_max);
	const auto next = with_learner(leader.core->membership(), 2);
	c.step(leader, ChangeMembership{1, next}); c.step(leader, ChangeMembership{2, next});
	c.run(10 * timing.election_max);
	check(learner.core->committed() == 2 && learner.core->leader() == 1, "the learner follows, at the change's commit");
	const Term before = leader.core->term();
	leader.restart(); leader.batches.clear(); leader.now = c.now; leader.start(); c.pump();
	c.run(10 * timing.election_max);
	check(leader.core->role() == Role::Leader && leader.core->term() == before + 1 && leader.core->noop_deferred() && leader.core->committed() == 2,
		"the new process leads the next term, lazy at commit 2");
	check(learner.core->leader() == 1 && learner.core->term() == before + 1 && learner.core->committed() == 2, "the learner follows the new term at commit 2");
	return c;
}

// N3: a lazy leader rests once its commit is its last index and every learner matched it, with
// no write: over 100 election timeouts neither replica wakes or sends.
void learner_rest() {
	auto c = lazy_over_learner(resting);
	auto& leader = c.node(1);
	check(c.rest(), "the lazy leader and its learner rest, no timer armed");
	c.reset();
	c.run(100 * resting.election_max);
	check(c.wakes == 0 && c.frames == 0, "learner_rest: " + std::to_string(c.wakes) + " wakes and " + std::to_string(c.frames) + " frames in 100 election timeouts at rest, none expected");
	check(c.rest() && leader.core->noop_deferred() && !leader.persists_log_since(0), "still at rest and lazy: rest appends nothing");
	std::printf("learner_rest: %zu wakes, %zu frames in 100 election timeouts\n", c.wakes, c.frames);
}

// A write leaves the learner behind: it wakes the lazy leader, which places the NoOp and the
// command, keeps sending while the learner hears nothing, and rests again once it matched both.
void learner_behind() {
	auto c = lazy_over_learner(resting);
	auto& leader = c.node(1); auto& learner = c.node(2);
	check(c.rest(), "the group rests before the write");
	c.drop = [](NodeId to) { return to == 2; };
	c.step(leader, Propose{10, "a"});
	check(leader.placed.contains(10) && leader.placed[10] == 4 && leader.core->committed() == 4 && !leader.core->noop_deferred(), "the write places at 4 behind the NoOp at 3, committed");
	check(!leader.core->resting(), "the write wakes the leader");
	c.reset();
	c.run(10 * resting.election_max);
	check(!leader.core->resting() && c.woke[1] > 0 && c.dropped > 0 && learner.core->committed() == 2,
		"learner_behind: the leader stays awake over the lost learner: " + std::to_string(c.woke[1]) + " wakes, " + std::to_string(c.dropped) + " frames lost");
	c.drop = nullptr;
	c.run(10 * resting.election_max);
	check(learner.core->last_index() == 4 && learner.core->committed() == 4, "the learner matches 4 and commits it");
	check(c.rest(), "both rest again at 4");
	c.reset();
	c.run(100 * resting.election_max);
	check(c.wakes == 0 && c.frames == 0, "learner_behind: " + std::to_string(c.wakes) + " wakes at rest after the write, none expected");
}

// A new learner wakes the lazy leader at rest: the change appends the NoOp first (NotReady), then
// places; the leader replicates to both learners and rests once both matched. Frames are delivered
// within the step, so a round can end, and the leader rest again, inside it.
void new_learner() {
	auto c = lazy_over_learner(resting);
	auto& leader = c.node(1); auto& learner = c.node(2);
	check(c.rest(), "the group rests before the change");
	auto& third = c.add(3, {}); third.start();
	const auto next = with_learner(leader.core->membership(), 3);
	c.step(leader, ChangeMembership{20, next});
	check(leader.rejected.contains(20) && leader.rejected[20] == RejectReason::NotReady && !leader.core->noop_deferred() && leader.core->committed() == 3,
		"the change answers NotReady behind the NoOp at 3");
	check(learner.core->last_index() == 3, "new_learner: the change wakes the leader: the NoOp reaches the learner");
	c.step(leader, ChangeMembership{21, next});
	check(leader.placed.contains(21) && leader.placed[21] == 4 && leader.core->membership() == next, "the change then places at 4");
	c.run(10 * resting.election_max);
	check(third.core->last_index() == 4 && third.core->committed() == 4 && third.core->leader() == 1, "the new learner matches 4 and commits it");
	check(learner.core->last_index() == 4 && learner.core->committed() == 4, "the first learner matches 4 too");
	// A learner whose last frame committed the change stays awake, with no timer: its rest needs
	// that membership durably committed (quiescence.md), and no frame follows the leader's rest.
	check(leader.core->resting() && c.unarmed(), "the leader rests again at 4 and no replica arms a timer:" + c.state());
	c.reset();
	c.run(100 * resting.election_max);
	check(c.wakes == 0 && c.frames == 0, "new_learner: " + std::to_string(c.wakes) + " wakes at rest after the change, none expected");
}

// The host's AppendNoOp wakes a lazy leader at rest: the NoOp reaches the learner, and both rest
// again at its commit.
void noop_at_rest() {
	auto c = lazy_over_learner(resting);
	auto& leader = c.node(1); auto& learner = c.node(2);
	check(c.rest(), "the group rests before the request");
	c.reset();
	c.step(leader, AppendNoOp{30});
	check(leader.placed.contains(30) && leader.placed[30] == 3 && leader.core->committed() == 3 && !leader.core->noop_deferred(), "the NoOp places at 3, committed");
	check(c.frames > 0, "noop_at_rest: the request wakes the leader, which sends at once: " + std::to_string(c.frames) + " frames");
	c.run(10 * resting.election_max);
	check(learner.core->last_index() == 3 && learner.core->committed() == 3, "noop_at_rest: the learner matches the NoOp at 3 and commits it");
	check(c.rest(), "both rest again at 3");
}

// A3 (a probe, no checks): a read-only group of a lazy lone voter and one learner at the default
// Timing with quiescence, over one minute of the clock once settled.
void idle_wakes() {
	Timing timing; timing.quiesce = true;
	auto c = lazy_over_learner(timing);
	c.reset();
	c.run(60'000);
	std::printf("idle_wakes: per minute idle (heartbeat %llu ms): leader %zu wakes, learner %zu wakes, %zu frames; leader %s, learner %s\n",
		(unsigned long long)timing.heartbeat, c.woke[1], c.woke[2], c.frames, c.node(1).core->resting() ? "at rest" : "awake",
		c.node(2).core->resting() ? "at rest" : "awake");
}

// Row 9: a lazy leader's closed state reopens a new Core in its term, still lazy and serving
// reads; a record claiming a leader with no entry of its term where condition (1) fails is stale.
void reopen() {
	Node n(1, {1});
	n.elect();
	n.step(Propose{1, "a"});
	n.checkpoint_now();
	n.restart();
	n.elect();
	auto closed = n.core->closed_state();
	check(closed && n.core->noop_deferred(), "a lazy leader has a closed state");
	if (!closed) { return; }
	const auto term = n.core->term();
	n.restart(); n.batches.clear();
	check(n.core->reopen(*closed), "the record matches the recovered state");
	n.start();
	check(n.core->role() == Role::Leader && n.core->term() == term && n.core->noop_deferred(), "it resumes its term, lazy");
	n.step(Read{2});
	check(n.ready[2] == 2 && n.batches.empty(), "and reads at its commit, writing nothing");
	n.step(Propose{3, "b"});
	check(n.placed[3] == 4 && !n.core->noop_deferred(), "its first write places the NoOp at 3, b at 4");
	// A three-voter group cannot reopen lazy: the record is refused as stale.
	Node m(1, {1, 2, 3});
	ClosedState lazy_claim{HardState{1, 1, 0}, LogBoundary{0, 0}, m.core->membership(), 0, 1};
	check(!m.core->reopen(lazy_claim), "a leader with no entry of its term reopens only under condition (1)");
}

// Row 11: at one entry per batch the NoOp cannot ride with a write, so condition (1) fails: the
// election appends it in its own batch, the first write places behind it, and a lazy leader's
// record from a two-entry policy reopens as stale.
void batch_one() {
	Node n(1, {1});
	n.one_per_batch(); n.restart();
	n.elect();
	check(n.core->role() == Role::Leader && !n.core->noop_deferred(), "a lone voter at one entry per batch leads, not lazy");
	auto logs = n.log_batches();
	check(!n.batches.empty() && n.batches[0].hard && !n.batches[0].log && logs.size() == 1 && logs[0].entries.size() == 1 &&
		logs[0].entries[0].kind == EntryKind::NoOp && logs[0].entries[0].index == 1, "the ballot, then the NoOp at 1 in a batch of its own");
	check(n.core->takes(1), "the first proposal is taken");
	n.step(Propose{1, "a"});
	logs = n.log_batches();
	check(n.placed[1] == 2 && n.core->committed() == 2 && logs.size() == 2 && logs[1].entries.size() == 1 && logs[1].entries[0].kind == EntryKind::Command &&
		logs[1].entries[0].index == 2, "a places at 2, alone in its batch, and commits");
	// A lazy record from a two-entry policy reopens stale at one entry per batch.
	Node m(1, {1});
	m.elect(); m.step(Propose{1, "a"}); m.checkpoint_now();
	m.restart(); m.elect();
	auto closed = m.core->closed_state();
	check(closed && m.core->noop_deferred(), "a lazy leader at two entries per batch has a closed state");
	if (!closed) { return; }
	m.one_per_batch(); m.restart();
	check(!m.core->reopen(*closed), "its record is stale at one entry per batch: an election follows");
	m.retained = {}; m.limits = {}; m.restart();
	check(m.core->reopen(*closed), "and matches at two");
}

// The closed hard state's bytes: round trip, damage refused, and refused under any fixed
// configuration but the one it was closed under.
void closed_hard() {
	HardState h{9, 1, 40};
	const auto c = config(1, {1});
	auto bytes = encode_closed_hard(h, c);
	check(bytes.size() == 40 && decode_closed_hard(bytes, c) == h, "RFTHARD2 round-trips in 40 bytes");
	// Byte 7 is the version digit: '2' flipped is RFTHARD3, unsupported by name; any other
	// flipped byte is Corruption.
	for (std::size_t i = 0; i < bytes.size(); ++i) {
		auto damaged = bytes; damaged[i] ^= 1;
		std::string refusal;
		try { decode_closed_hard(damaged, c); refusal = "decoded"; }
		catch (const kronuz::journal::Unsupported& e) { refusal = "Unsupported " + e.family() + " " + std::to_string(e.found()); }
		catch (const kronuz::journal::Corruption&) { refusal = "Corruption"; }
		const std::string expected = i == 7 ? "Unsupported RFTHARD 3" : "Corruption";
		check(refusal == expected, "flipped byte " + std::to_string(i) + ": expected " + expected + ", got " + refusal);
	}
	auto other_cluster = c, other_configuration = c, other_voters = config(1, {1, 2}), other_local = config(2, {2});
	other_cluster.cluster[0] = 'M'; other_configuration.configuration[0] = 'Y';
	for (const auto& other : {other_cluster, other_configuration, other_voters, other_local, config(1, {})}) {
		std::string why;
		try { decode_closed_hard(bytes, other); } catch (const kronuz::journal::Corruption& e) { why = e.what(); }
		check(why == "stored fixed configuration does not match", "another fixed configuration is refused: " + why);
	}
}

// Recovery's merge of a closed record's hard state: the later of the bundle's and the
// record's, the next batch at the record's sequence; one vote per term.
void supersede() {
	Node n(1, {1});
	n.elect(); n.step(Propose{1, "a"}); n.checkpoint_now();
	const auto state = *n.checkpoint;
	check(state.hard.term == 1 && state.hard.voted_for == 1u && state.hard.commit_index == 2, "the bundle holds term 1, the vote, commit 2");
	auto merged = [&](HardState closed, std::uint64_t sequence) {
		Recovery r(n.fixed); r.restore(state, n.covered); r.supersede(sequence, closed); return r.finish(sequence).hard;
	};
	check(merged({3, 1, 2}, n.covered + 2) == HardState{3, 1, 2}, "a record's later term wins, and recovery ends at its sequence");
	check(merged({1, 1, 2}, n.covered) == state.hard, "an earlier or equal one leaves the bundle's");
	bool refused = false;
	try { merged({1, 2, 2}, n.covered); } catch (const kronuz::journal::Corruption&) { refused = true; }
	check(refused, "a record voting otherwise in the bundle's term is corruption");
	// A follower's bundle in term T with no vote (it learned T from an append) and its record
	// voting X in T: recovery keeps X, or the node can vote again in T.
	auto unvoted = state; unvoted.hard.voted_for.reset();
	auto unvoted_merge = [&](HardState closed) {
		Recovery r(n.fixed); r.restore(unvoted, n.covered); r.supersede(n.covered + 1, closed); return r.finish(n.covered + 1).hard;
	};
	check(unvoted_merge({1, 2, 2}) == HardState{1, 2, 2}, "a record's vote in the bundle's term, where the bundle has none, is kept");
	check(unvoted_merge({1, std::nullopt, 2}) == HardState{1, std::nullopt, 2}, "a record with no vote leaves none");
	check(merged({1, std::nullopt, 2}, n.covered) == state.hard, "a record with no vote leaves the bundle's vote in its term");
	refused = false;
	try { merged({3, 1, 9}, n.covered + 1); } catch (const kronuz::journal::Corruption&) { refused = true; }
	check(refused, "a commit beyond the recovered log is corruption");
	Recovery r(n.fixed); r.restore(state, n.covered); r.supersede(n.covered + 2, {3, 1, 2});
	refused = false;
	try { r.replay(n.covered + 2, encode_storage_batch(StorageBatch{HardState{4, 1, 2}, std::nullopt})); } catch (const kronuz::journal::Corruption&) { refused = true; }
	check(refused, "a batch the record superseded does not replay");
}

const std::map<std::string, void (*)()> cases{
	{"supersede", &supersede},
	{"election", &election}, {"first_write", &first_write}, {"several_voters", &several_voters},
	{"crash_commit_below_last", &crash_commit_below_last}, {"change_membership", &change_membership},
	{"host_request", &host_request}, {"learner_read", &learner_read}, {"learner_rest", &learner_rest}, {"learner_behind", &learner_behind},
	{"new_learner", &new_learner}, {"noop_at_rest", &noop_at_rest}, {"idle_wakes", &idle_wakes}, {"reopen", &reopen}, {"closed_hard", &closed_hard},
	{"batch_one", &batch_one},
};

} // namespace

int main(int argc, char** argv) {
	if (argc > 1) {
		auto found = cases.find(argv[1]);
		if (found == cases.end()) { std::printf("unknown case %s\n", argv[1]); return 2; }
		found->second();
	} else {
		for (const auto& [name, run] : cases) { run(); }
	}
	if (failures) { std::printf("%d failures\n", failures); return 1; }
	std::printf("lazy_noop_test: ok\n");
	return 0;
}
