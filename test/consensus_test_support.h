// The consensus suite's shared fixtures: the check counters, Core and Host harnesses, the Network and the checkpoint fixture
#pragma once

#include "consensus/core.h"
#include "consensus/membership.h"
#include "consensus/admission.h"
#include "consensus/storage.h"
#include "consensus/checkpoint.h"
#include "consensus/snapshot.h"
#include "journal/journal.h"
#include "completion/posix.h"
#include "journal/store.h"
#include <deque>
#include <functional>
#include <iostream>
#include <memory>
#include <random>

using namespace kronuz::consensus;

namespace consensus_test_detail {
constexpr kronuz::journal::PosixIOOptions full_flush{kronuz::journal::FlushMode::full};
// The unit tests run on a compact timing profile (ticks of 10 to 20); the library default is
// Track C's R4 profile, which the liveness test covers.
constexpr Timing compact{20, 40, 100, 200, 60000};
struct TestCore : Core {
	TestCore(FixedConfiguration c, RecoveredState s, Limits l = {}, Timing t = compact) : Core(std::move(c), std::move(s), l, t) {}
};
inline int checks = 0, failures = 0;
inline void check(bool value, std::string_view message) {
	++checks;
	if (!value) { ++failures; std::cerr << "FAIL: " << message << '\n'; }
}
template <class Function> bool throws(Function&& function) {
	try { function(); return false; } catch (const std::exception&) { return true; }
}
inline FixedConfiguration config(NodeId local, std::size_t voters = 3) {
	FixedConfiguration result; result.cluster[0] = 'C'; result.configuration[0] = 'V'; result.local = local;
	for (NodeId node = 1; node <= voters; ++node) { result.voters.push_back(node); }
	return result;
}
inline RecoveredState empty(NodeId local, std::size_t voters = 3) {
	RecoveredState state; state.configuration = config(local, voters); return state;
}
template <class T> const T* find(const Actions& actions) {
	for (const auto& action : actions) { if (auto value = std::get_if<T>(&action)) { return value; } }
	return nullptr;
}

// Ticks a multi-voter core past its election timeout and grants its pre-votes (Track C,
// D7) from enough peers to start the campaign; returns the actions that hold the ballot.
inline Actions campaign(Core& core, Tick tick) {
	auto actions = core.step(tick);
	if (find<Persist>(actions)) { return actions; }  // a single voter campaigns at once
	std::size_t granted = 1;
	const std::size_t quorum = core.configuration().voters.size() / 2 + 1;
	for (const auto& action : actions) {
		auto send = std::get_if<Send>(&action);
		auto request = send ? std::get_if<PreVoteRequest>(&send->message) : nullptr;
		if (!request || granted >= quorum) { continue; }
		auto reply = core.step(Receive{send->peer, PreVoteResponse{core.term(), request->term, true}});
		++granted;
		if (granted >= quorum) { return reply; }
	}
	return actions;
}

struct Host {
	NodeId id;
	Limits limits;
	std::unique_ptr<TestCore> core;
	std::vector<std::string> journal;
	std::vector<std::string> applied_commands;
	std::vector<Entry> applied_entries;  // every applied entry, so a test can restore an image at an index
	std::vector<RequestId> ready_reads;
	std::optional<Persist> pending;
	std::optional<Committed> applying;
	bool auto_persist = true, auto_apply = true;
	bool verify_replay = true;  // off once an install puts state the test journal cannot hold
	explicit Host(NodeId local, std::size_t voters = 3, Limits bounds = {}) : id(local), limits(bounds), core(std::make_unique<TestCore>(config(local, voters), empty(local, voters), bounds)) {
		journal.push_back(encode_initialization(config(local, voters)));
	}
	// A joiner (Track C, D5): no voters, a join record, an empty membership.
	Host(NodeId local, FixedConfiguration joiner, Limits bounds = {}) : id(local), limits(bounds) {
		RecoveredState state; state.configuration = joiner; state.membership = Membership{};
		core = std::make_unique<TestCore>(joiner, std::move(state), bounds);
		journal.push_back(encode_join(joiner));
	}
	RecoveredState recovered() const {
		Recovery recovery(core->configuration(), limits);
		for (std::size_t i = 0; i < journal.size(); ++i) { recovery.replay(i + 1, journal[i]); }
		return recovery.finish(journal.size());
	}
	void restart() {
		auto state = recovered(); auto configuration = state.configuration;
		core = std::make_unique<TestCore>(std::move(configuration), std::move(state), limits);
		pending.reset(); applying.reset(); applied_commands.clear(); applied_entries.clear(); ready_reads.clear();
	}
};
struct Envelope { NodeId from, to; Message message; };
struct Network {
	std::map<NodeId, std::unique_ptr<Host>> hosts;
	std::deque<Envelope> network;
	std::set<NodeId> isolated;
	std::set<std::pair<NodeId, NodeId>> cut;  // one-way: (from, to) messages are lost
	std::vector<SnapshotNeeded> snapshots;  // requested by leaders; the test drives each transfer
	std::uint64_t now = 0;
	explicit Network(std::size_t count = 3, Limits limits = {}) {
		for (NodeId i = 1; i <= count; ++i) { hosts.emplace(i, std::make_unique<Host>(i, count, limits)); }
	}
	Host& host(NodeId id) { return *hosts.at(id); }
	void consume(NodeId id, Actions actions) {
		auto& host = this->host(id);
		for (auto& action : actions) {
			if (auto persist = std::get_if<Persist>(&action)) {
				check(!host.pending, "only one disk batch outstanding"); host.pending = std::move(*persist);
				if (host.auto_persist) { complete_disk(id); }
			} else if (auto send = std::get_if<Send>(&action)) {
				network.push_back(Envelope{id, send->peer, std::move(send->message)});
			} else if (auto committed = std::get_if<Committed>(&action)) {
				check(!host.applying, "only one application batch outstanding"); host.applying = std::move(*committed);
				if (host.auto_apply) { complete_apply(id); }
			} else if (auto ready = std::get_if<ReadReady>(&action)) { host.ready_reads.push_back(ready->request); }
			else if (auto needed = std::get_if<SnapshotNeeded>(&action)) { snapshots.push_back(*needed); }
			else if (std::holds_alternative<Fenced>(action)) { check(false, "normal deterministic host unexpectedly fenced"); }
		}
	}
	void complete_disk(NodeId id) {
		auto& host = this->host(id);
		if (!host.pending) { throw std::logic_error("missing pending disk batch"); }
		auto pending = std::move(*host.pending); host.pending.reset();
		host.journal.push_back(encode_storage_batch(pending.batch));
		// Semantic storage replay checks each completed batch, not just CRCs.
		if (host.verify_replay) { host.recovered(); }
		consume(id, host.core->step(Persisted{pending.token}));
		check(!host.verify_replay || host.core->durable_hard_state() == host.recovered().hard, "durable hard state agrees with storage replay");
	}
	void complete_apply(NodeId id) {
		auto& host = this->host(id);
		if (!host.applying) { throw std::logic_error("missing application batch"); }
		auto committed = std::move(*host.applying); host.applying.reset();
		for (const auto& entry : committed.entries) {
			if (entry.kind == EntryKind::Command) { host.applied_commands.push_back(entry.payload); }
			host.applied_entries.push_back(entry);
		}
		consume(id, host.core->step(Applied{committed.entries.back().index}));
	}
	void start() {
		for (auto& [id, host] : hosts) {
			consume(id, host->core->step(Tick{now, 100 + 20 * (id - 1)}));
			consume(id, host->core->step(Start{}));
		}
	}
	void tick(std::uint64_t time) {
		now = time;
		for (auto& [id, host] : hosts) { consume(id, host->core->step(Tick{time, 100 + 20 * (id - 1)})); }
	}
	void elect(NodeId id = 1) {
		now = 100;
		consume(id, host(id).core->step(Tick{100, 100})); pump();
		check(host(id).core->role() == Role::Leader, "fixed voter majority elects leader");
	}
	void pump(std::size_t bound = 10000) {
		while (!network.empty() && bound--) {
			auto envelope = std::move(network.front()); network.pop_front();
			if (isolated.contains(envelope.from) || isolated.contains(envelope.to) || cut.contains({envelope.from, envelope.to}) || !hosts.contains(envelope.to)) { continue; }
			consume(envelope.to, host(envelope.to).core->step(Tick{now, 100 + 20 * (envelope.to - 1)}));
			consume(envelope.to, host(envelope.to).core->step(Receive{envelope.from, std::move(envelope.message)}));
		}
		check(network.empty(), "message delivery drains within deterministic bound");
	}
};

const AppendRequest* append_to(const Actions& actions, NodeId peer);

inline const AppendRequest* append_to(const Actions& actions, NodeId peer) {
	for (const auto& action : actions) {
		if (auto send = std::get_if<Send>(&action); send && send->peer == peer) {
			if (auto request = std::get_if<AppendRequest>(&send->message)) { return request; }
		}
	}
	return nullptr;
}
// Snapshot and retry tests run a leader for long stretches with one peer answering; a long
// election_max keeps CheckQuorum (Track C, D7) out of what they measure.
inline Timing patient() { Timing t = compact; t.election_max = 1'000'000'000; return t; }
inline Actions elect_checkpoint_fixture(Core& core) {
	core.step(Start{}); if (core.committed() > core.applied()) { core.step(Applied{core.committed()}); }
	auto election = campaign(core, Tick{100, 100}); auto vote = find<Persist>(election);
	if (!vote) { throw std::runtime_error("fixture election ballot"); }
	core.step(Persisted{vote->token}); auto majority = core.step(Receive{2, VoteResponse{core.term(), true}});
	auto noop = find<Persist>(majority); if (!noop) { throw std::runtime_error("fixture no-op"); }
	return core.step(Persisted{noop->token});
}
}  // namespace consensus_test_detail

// The cases each piece defines, which main runs.
void persistence_barriers();
void delayed_completions_do_not_campaign();
void prevote_guard_checkquorum();
void replication_and_restart();
void affirmative_majority_and_inheritance();
void simultaneous_completions();
void reads_and_partitions();
void overlapping_reads_preserve_data();
void application_lag_does_not_spin_reads();
void stale_rpc_and_failure_transitions();
void late_append_responses();
void late_append_read_probe();
void stale_append_responses();
void membership_formats();
void membership_scripts();
void terminal_retirement();
void leadership_transfer();
void witnesses();
void checkpoint_with_configuration_suffix();
void founding_records();
void limits_by_position();
void learner_install_and_promotion();
void local_checkpoint_core();
void compacted_index_exhaustion();
void compacted_replication();
void late_append_during_snapshot();
void heal_after_checkpoint_past_stale_match();
void checkpoint_semantic_recovery();
void portable_snapshot_descriptors();
void portable_snapshot_installation();
void snapshot_timeout_retries();
void snapshot_sender_correlation();
void snapshot_sender_keepalive_pacing();
void snapshot_sender_retries_and_retention();
void snapshot_sender_lost_ack_and_terms();
void snapshot_sender_receiver_contact();
void snapshot_sender_restart_clock_and_admission();
void snapshot_sender_maximum_fanout();
void bounds_and_semantic_recovery();
void real_journal_integration();
void real_store_integration();
void repair_at_or_below_commit();
void reordered_crash_schedules(std::size_t voters, std::uint64_t seed);
void event_admission_plans();
void storage_footprint_plans();
void recovered_delivery_byte_bound();
