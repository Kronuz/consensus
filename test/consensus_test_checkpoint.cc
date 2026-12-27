// Core's local checkpoints: compaction, replication past a boundary, healing and semantic recovery
#include "consensus_test_support.h"

using namespace consensus_test_detail;

void local_checkpoint_core() {
	auto state = empty(1); state.hard = HardState{1, 2, 3};
	for (Index index = 1; index <= 4; ++index) { state.entries.push_back(Entry{index, 1, EntryKind::Command, "value"}); }
	Limits limits; limits.rpc_entries = 1;
	TestCore core(config(1), state, limits);
	core.step(Start{}); auto second = core.step(Applied{1});
	check(find<Committed>(second) && find<Committed>(second)->first == 2, "checkpoint fixture has an outstanding application range");
	auto invalid = core.step(LocalCheckpoint{10, 7, 2, 1, config(1).cluster, config(1).configuration});
	check(find<Reject>(invalid) && !core.busy(), "checkpoint cannot include unapplied state");
	auto action = core.step(LocalCheckpoint{11, 7, 1, 1, config(1).cluster, config(1).configuration});
	auto checkpoint = find<PersistCheckpoint>(action);
	check(checkpoint && checkpoint->state.base_index == 1 && checkpoint->state.applied_index == 1 && checkpoint->state.entries.size() == 3 && checkpoint->state.entries.back().index == 4,
		"checkpoint captures the full suffix including uncommitted entries");
	if (!checkpoint) { return; }
	auto token = checkpoint->token;
	check(core.step(Persisted{token + 1}).empty() && core.base_index() == 0, "wrong checkpoint completion cannot compact");
	auto rejected = core.step(Propose{12, "busy"}); check(find<Reject>(rejected), "checkpoint cutover reserves persistence admission");
	core.step(Applied{2}); check(core.applied() == 2 && core.base_index() == 0, "reliable application completion survives pending checkpoint");
	auto completion = core.step(Persisted{token});
	check(core.base_index() == 1 && core.applied() == 2 && core.last_index() == 4 && find<CheckpointPublished>(completion), "checkpoint completion preserves newer live application state");
	check(find<Committed>(completion) && find<Committed>(completion)->first == 3, "checkpoint completion delivers only remaining unapplied entries");
	core.step(Applied{3});
	check(core.step(Persisted{token}).empty() && core.base_index() == 1, "duplicate checkpoint completion cannot compact twice");
	auto prefix = core.step(Receive{2, AppendRequest{1, 90, 0, 0, 3, 0, {}}});
	auto reply = find<Send>(prefix);
	check(reply && std::get<AppendResponse>(reply->message).compacted && std::get<AppendResponse>(reply->message).compacted->index == 1, "compacted follower reports its explicit boundary");
	TestCore restored(config(1), checkpoint->state, limits); auto replay = restored.step(Start{});
	check(restored.applied() == 1 && find<Committed>(replay) && find<Committed>(replay)->first == 2, "checkpoint restart replays committed suffix above application boundary");
	auto failure = restored.step(StorageFault{"artifact preparation failed"});
	check(restored.role() == Role::Fenced && find<Fenced>(failure), "out-of-band storage failure fences without pending persistence");
}


void compacted_index_exhaustion() {
	for (Index base : {std::numeric_limits<Index>::max() - 1, std::numeric_limits<Index>::max() - 2, std::numeric_limits<Index>::max() - 3}) {
		auto state = empty(1, 1); state.base_index = state.applied_index = state.hard.commit_index = base;
		state.base_term = state.hard.term = 1;
		TestCore core(config(1, 1), state); core.step(Start{}); auto election = campaign(core, Tick{100, 100});
		auto vote = find<Persist>(election); check(vote, "near-exhausted voter durably records its ballot"); if (!vote) { continue; }
		auto elected = core.step(Persisted{vote->token});
		if (base == std::numeric_limits<Index>::max() - 1) {
			check(core.role() == Role::Follower && !find<Persist>(elected) && core.last_index() == base, "index exhaustion prevents an unrepresentable election no-op");
		} else {
			// A lone voter defers its no-op (docs/mechanisms/lazy-noop.md): a proposal that needs it
			// and its own index is refused, and the no-op alone stays admissible.
			check(core.role() == Role::Leader && core.noop_deferred() && !find<Persist>(elected), "the near-exhausted lone voter leads lazily");
			if (base == std::numeric_limits<Index>::max() - 3) {
				// Room for both: the no-op at max - 2, the command at max - 1, the last representable index.
				auto placed = core.step(Propose{1, "fits"}); auto batch = find<Persist>(placed);
				check(batch && batch->batch.log && batch->batch.log->entries.size() == 2 && batch->batch.log->entries.front().kind == EntryKind::NoOp &&
					batch->batch.log->entries.back().index == std::numeric_limits<Index>::max() - 1 && !core.noop_deferred(), "the no-op and a proposal fit below the exhausted index");
				continue;
			}
			auto refused = core.step(Propose{1, "cannot wrap"});
			check(find<Reject>(refused) && !find<Persist>(refused) && core.last_index() == base && core.noop_deferred(), "index exhaustion counts the deferred no-op against a proposal");
			auto requested = core.step(AppendNoOp{2}); auto noop = find<Persist>(requested); check(noop && noop->batch.log->entries.back().index == base + 1, "final representable election no-op remains admissible");
			if (!noop) { continue; } auto commit = core.step(Persisted{noop->token}); auto persist_commit = find<Persist>(commit);
			if (persist_commit) { core.step(Persisted{persist_commit->token}); }
			auto proposal = core.step(Propose{1, "cannot wrap"});
			check(find<Reject>(proposal) && !find<Persist>(proposal) && core.last_index() == base + 1, "index exhaustion rejects proposal without wraparound");
		}
	}
}

void compacted_replication() {
	auto state = empty(1); state.hard = HardState{1, 1, 2};
	for (Index index = 1; index <= 3; ++index) { state.entries.push_back(Entry{index, 1, EntryKind::Command, "value"}); }
	TestCore core(config(1), state); auto traffic = elect_checkpoint_fixture(core); auto first = append_to(traffic, 2);
	if (!first) { throw std::runtime_error("fixture first flight"); }
	auto rewind = core.step(Receive{2, AppendResponse{2, first->rpc, false, 0, 1, 0}}); auto old = append_to(rewind, 2);
	if (!old) { throw std::runtime_error("fixture prefix flight"); }
	auto hint = core.step(Receive{2, AppendResponse{2, old->rpc, false, 0, 3, 0, LogBoundary{2, 1}}});
	check(core.committed() == 2 && !find<Persist>(hint), "compacted boundary hint grants no commitment evidence");
	auto retry = core.step(Tick{140, 100}); auto verified = append_to(retry, 2);
	check(verified && verified->previous == 2, "compacted boundary selects a fresh Append prefix to verify");
	if (!verified) { return; }
	auto advance = core.step(Receive{2, AppendResponse{2, verified->rpc, true, 4, 5, verified->read_probe}});
	auto commit = find<Persist>(advance); check(commit && core.committed() == 2, "verified fresh Append stages commitment behind durability");
	if (!commit) { return; } core.step(Persisted{commit->token}); core.step(Applied{4});
	auto read = core.step(Read{80}); auto probe = append_to(read, 2); if (!probe) { throw std::runtime_error("fixture read probe"); }
	// A refusal of this term and start answers a frame sent after the probe (read-lease.md).
	auto refused = core.step(Receive{2, AppendResponse{2, probe->rpc, false, 0, 5, probe->read_probe, LogBoundary{4, 2}}});
	check(find<ReadReady>(refused), "a compacted refusal of this start echoing the probe confirms the read");
	core.step(Read{81});
	auto retries = core.step(Tick{180, 100}); auto fresh = append_to(retries, 2);
	if (!fresh) { throw std::runtime_error("fixture fresh read probe"); }
	auto ready = core.step(Receive{2, AppendResponse{2, fresh->rpc, true, 4, 5, fresh->read_probe}});
	check(find<ReadReady>(ready), "fresh verified Append establishes the pending read quorum");

	state.base_index = state.applied_index = 2; state.base_term = 1; state.entries.erase(state.entries.begin(), state.entries.begin() + 2);
	TestCore compacted(config(1), state, {}, patient()); auto election = elect_checkpoint_fixture(compacted); auto append = append_to(election, 2);
	if (!append) { throw std::runtime_error("compacted fixture flight"); }
	auto needed = compacted.step(Receive{2, AppendResponse{2, append->rpc, false, 0, 1, 0}});
	check(find<SnapshotNeeded>(needed), "leader requests snapshot when a peer needs compacted history");
	for (std::uint64_t tick = 140; tick <= 340; tick += 40) {
		auto actions = compacted.step(Tick{tick, 100});
		check(!find<SnapshotNeeded>(actions) && compacted.role() == Role::Leader, "lagging peer cannot spin snapshot requests or fence leader");
	}


	auto empty_suffix = empty(1); empty_suffix.base_index = empty_suffix.applied_index = empty_suffix.hard.commit_index = 2;
	empty_suffix.base_term = empty_suffix.hard.term = 1;
	TestCore boundary_only(config(1), empty_suffix); auto boundary_traffic = elect_checkpoint_fixture(boundary_only); auto boundary_append = append_to(boundary_traffic, 2);
	if (!boundary_append) { throw std::runtime_error("empty suffix flight"); }
	check(boundary_append->previous == 2 && boundary_append->previous_term == 1, "empty retained suffix election uses checkpoint boundary term");
	auto boundary_ack = boundary_only.step(Receive{2, AppendResponse{2, boundary_append->rpc, true, 3, 4, 0}}); auto boundary_commit = find<Persist>(boundary_ack);
	if (!boundary_commit) { throw std::runtime_error("empty suffix commit"); } boundary_only.step(Persisted{boundary_commit->token}); boundary_only.step(Applied{3});
	auto boundary_read = boundary_only.step(Read{81}); auto boundary_probe = append_to(boundary_read, 2);
	if (!boundary_probe) { throw std::runtime_error("empty suffix read"); }
	auto boundary_ready = boundary_only.step(Receive{2, AppendResponse{2, boundary_probe->rpc, true, 3, 4, boundary_probe->read_probe}});
	check(find<ReadReady>(boundary_ready), "empty recovered suffix supports election replication and fresh quorum reads");

	state = empty(1); state.hard = HardState{1, 1, 2};
	for (Index index = 1; index <= 3; ++index) { state.entries.push_back(Entry{index, 1, EntryKind::Command, "value"}); }
	TestCore crossing(config(1), state); traffic = elect_checkpoint_fixture(crossing); first = append_to(traffic, 2);
	rewind = crossing.step(Receive{2, AppendResponse{2, first->rpc, false, 0, 1, 0}}); old = append_to(rewind, 2);
	if (!old) { throw std::runtime_error("crossing fixture flight"); } auto rpc = old->rpc;
	auto publication = crossing.step(LocalCheckpoint{90, 1, 2, 1, config(1).cluster, config(1).configuration}); auto checkpoint = find<PersistCheckpoint>(publication);
	if (!checkpoint) { throw std::runtime_error("crossing fixture checkpoint"); } crossing.step(Persisted{checkpoint->token});
	auto acknowledged = crossing.step(Receive{2, AppendResponse{2, rpc, true, 4, 5, 0}});
	check(crossing.base_index() == 2 && crossing.role() == Role::Leader && find<Persist>(acknowledged), "pre-cutover flight verifies its original suffix after local compaction");
}

// A late success while the peer installs a snapshot is dropped: the install owns its progress.
void late_append_during_snapshot() {
	auto state = empty(1); state.hard = HardState{1, 1, 2};
	for (Index index = 1; index <= 3; ++index) { state.entries.push_back(Entry{index, 1, EntryKind::Command, "value"}); }
	state.base_index = state.applied_index = 2; state.base_term = 1; state.entries.erase(state.entries.begin(), state.entries.begin() + 2);
	TestCore core(config(1), state, {}, patient()); auto election = elect_checkpoint_fixture(core); auto append = append_to(election, 2);
	if (!append) { throw std::runtime_error("snapshot fixture flight"); }
	const auto superseded = append->rpc;
	auto needed = core.step(Receive{2, AppendResponse{2, superseded, false, 0, 1, 0}});
	check(find<SnapshotNeeded>(needed) && core.awaiting_snapshot(2), "a compacted-history failure starts the install");
	auto late = core.step(Receive{2, AppendResponse{2, superseded, true, 3, 4, 0}});
	check(late.empty() && core.progress(2) == Index{0} && core.awaiting_snapshot(2), "a late success during the install changes nothing");
}

// A peer whose replies are lost holds the entries while the leader's record of its match stays
// stale, and the leader checkpoints past that match: after the heal the peer catches up by an
// append at the base within two heartbeats, with no install. A peer that lacks the entries still
// gets one once it refuses that append.
void heal_after_checkpoint_past_stale_match() {
	for (bool holds : {true, false}) {
		Network cluster(3); cluster.start(); cluster.elect(1);
		auto& leader = *cluster.host(1).core;
		auto round = [&](unsigned count) { for (unsigned i = 0; i < count; ++i) { cluster.tick(cluster.now + 10); cluster.pump(); } };
		for (RequestId r = 1; r <= 2; ++r) { cluster.consume(1, leader.step(Propose{r, "c" + std::to_string(r)})); cluster.pump(); }
		round(4);
		const Index stale = leader.progress(2).value_or(0);
		if (holds) { cluster.cut.insert({2, 1}); } else { cluster.isolated.insert(2); }
		for (RequestId r = 3; r <= 8; ++r) { cluster.consume(1, leader.step(Propose{r, "c" + std::to_string(r)})); cluster.pump(); round(2); }
		round(10);  // flights to 2 time out, back to its stale match
		const Index through = leader.applied();
		check(stale > 0 && leader.progress(2) == stale && through > stale && (cluster.host(2).core->last_index() == leader.last_index()) == holds,
			"heal setup: the leader's match for 2 is stale and 2 holds the entries only if its replies alone were lost");
		auto published = leader.step(LocalCheckpoint{300, 1, through, cluster.host(1).applied_entries.at(through - 1).term, config(1).cluster, config(1).configuration, leader.epoch()});
		auto checkpoint = find<PersistCheckpoint>(published);
		if (!checkpoint) { check(false, "heal setup: the leader checkpoints past the stale match"); continue; }
		cluster.consume(1, leader.step(Persisted{checkpoint->token}));
		round(10);  // flights time out again, now below the base
		cluster.cut.clear(); cluster.isolated.clear();
		const auto healed = cluster.now, bound = healed + 2 * compact.heartbeat;
		auto needed = [&] { return std::any_of(cluster.snapshots.begin(), cluster.snapshots.end(), [](const SnapshotNeeded& n) { return n.peer == 2; }); };
		while (cluster.now < bound && leader.progress(2) != leader.last_index() && !needed()) { round(1); }
		if (holds) {
			check(leader.progress(2) == leader.last_index() && !needed(), "a peer holding the entries catches up within two heartbeats of the heal, with no install");
		} else {
			check(needed() && leader.awaiting_snapshot(2) && leader.awaiting_snapshot(2)->boundary.index == through, "a peer lacking the entries gets an install at the base within two heartbeats of the heal");
		}
	}
}

void checkpoint_semantic_recovery() {
	auto state = empty(1); state.base_index = state.applied_index = 5; state.base_term = state.hard.term = 2; state.hard.commit_index = 260;
	for (Index index = 6; index <= 265; ++index) { state.entries.push_back(Entry{index, 2, EntryKind::Command, "retained"}); }
	kronuz::journal::ArtifactDescriptor application{}; application.identity[0] = 'A'; application.length = 17; application.checksum = 42;
	auto bytes = encode_checkpoint(CheckpointBundle{40, application, state});
	auto decoded = decode_checkpoint(bytes, config(1), 40, application);
	check(decoded.state.entries.size() == 260, "checkpoint decoder uses retained-log bound rather than Append RPC entry bound");
	check(!decoded.application_format, "legacy checkpoint application format remains unknown");
	for (std::uint32_t format : {std::uint32_t{0}, std::uint32_t{7}, std::numeric_limits<std::uint32_t>::max()}) {
		auto versioned = encode_checkpoint(CheckpointBundle{40, application, state, format});
		auto recovered = decode_checkpoint(versioned, config(1), 40, application);
		check(recovered.application_format == format && recovered.state.base_index == state.base_index && recovered.state.entries == state.entries && versioned.size() == bytes.size() + 4, "versioned checkpoint preserves explicit format including zero");
		for (std::size_t length = 0; length < versioned.size(); ++length) { check(throws([&] { decode_checkpoint(std::string_view(versioned).substr(0, length), config(1), 40, application); }), "every truncated versioned checkpoint fails closed"); }
	}
	Recovery recovery(config(1)); recovery.restore(std::move(decoded.state), 40);
	recovery.replay(41, encode_storage_batch(StorageBatch{HardState{3, 2, 260}, LogMutation{261, {{261, 3, EntryKind::Command, "replacement"}}}}));
	auto restored = recovery.finish(41);
	check(restored.base_index == 5 && restored.applied_index == 5 && restored.entries.back().index == 261 && restored.hard.commit_index == 260,
		"checkpoint semantic replay replaces only the uncommitted suffix with base-aware offsets");
	for (std::size_t length = 0; length < bytes.size(); ++length) {
		check(throws([&] { decode_checkpoint(std::string_view(bytes).substr(0, length), config(1), 40, application); }), "every truncated checkpoint bundle fails closed");
	}
	check(throws([&] { decode_checkpoint(bytes, config(2), 40, application); }), "checkpoint cannot import another local voter identity");
	check(throws([&] { decode_checkpoint(bytes, config(1), 41, application); }), "checkpoint cannot substitute covered storage sequence");
	auto different = application; ++different.length;
	check(throws([&] { decode_checkpoint(bytes, config(1), 40, different); }), "checkpoint application reference must match manifest dependency");
	state.hard.commit_index = 4;
	check(throws([&] { encode_checkpoint(CheckpointBundle{40, application, state}); }), "checkpoint cannot exceed durable commitment");
}
