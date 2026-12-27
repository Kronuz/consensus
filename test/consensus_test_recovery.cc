// Core's storage and recovery: bounds, the real journal and Store, repair, crash schedules, admission and footprint plans, delivery bytes
#include "consensus_test_support.h"

using namespace consensus_test_detail;

void bounds_and_semantic_recovery() {
	Limits limits; limits.log_entries = 4; limits.control_entries = 2;
	Network bounded(1, limits); bounded.start(); bounded.elect();
	bounded.consume(1, bounded.host(1).core->step(Propose{1, "first"}));
	auto full = bounded.host(1).core->step(Propose{2, "second"}); auto rejection = find<Reject>(full);
	check(rejection && rejection->reason == RejectReason::LogFull, "proposal admission retains control-entry reserve");
	check(bounded.host(1).core->last_index() == 2, "rejected admission neither truncates nor appends log");
	Recovery recovery(config(1)); recovery.replay(1, encode_initialization(config(1)));
	recovery.replay(2, encode_storage_batch(StorageBatch{HardState{1, 1, 0}, LogMutation{1, {{1, 1, EntryKind::Command, "old"}}}}));
	recovery.replay(3, encode_storage_batch(StorageBatch{HardState{2, 2, 0}, LogMutation{1, {{1, 2, EntryKind::Command, "replacement"}}}}));
	recovery.replay(4, encode_storage_batch(StorageBatch{HardState{2, 2, 1}, std::nullopt}));
	auto state = recovery.finish(4);
	check(state.entries.size() == 1 && state.entries.front().payload == "replacement" && state.hard.commit_index == 1,
		"logical suffix replacement replays from immutable storage operations");
	Recovery committed(config(1)); committed.replay(1, encode_initialization(config(1)));
	committed.replay(2, encode_storage_batch(StorageBatch{HardState{1, 1, 1}, LogMutation{1, {{1, 1, EntryKind::Command, "committed"}}}}));
	check(throws([&] { committed.replay(3, encode_storage_batch(StorageBatch{HardState{2, 2, 1}, LogMutation{1, {{1, 2, EntryKind::Command, "bad"}}}})); }),
		"replay cannot replace acknowledged committed prefix");
	check(throws([&] { committed.finish(2); }), "failed semantic replay cannot publish partial state");
	Recovery mismatch(config(2));
	check(throws([&] { mismatch.replay(1, encode_initialization(config(1))); }), "recovered state binds exact local voter configuration");
	Recovery ballot(config(1)); ballot.replay(1, encode_initialization(config(1)));
	ballot.replay(2, encode_storage_batch(StorageBatch{HardState{1, 1, 0}, std::nullopt}));
	check(throws([&] { ballot.replay(3, encode_storage_batch(StorageBatch{HardState{1, 2, 0}, std::nullopt})); }), "semantic replay rejects a second ballot in one term");
	Recovery content(config(1)); content.replay(1, encode_initialization(config(1)));
	content.replay(2, encode_storage_batch(StorageBatch{HardState{1, 1, 0}, LogMutation{1, {{1, 1, EntryKind::Command, "first"}}}}));
	check(throws([&] { content.replay(3, encode_storage_batch(StorageBatch{std::nullopt, LogMutation{1, {{1, 1, EntryKind::Command, "different"}}}})); }),
		"semantic replay rejects different content at the same index and term");

	RecoveredState retained = empty(2); retained.hard = HardState{1, 1, 0}; retained.entries = {{1, 1, EntryKind::Command, "first"}};
	TestCore conflict(config(2), std::move(retained)); conflict.step(Start{});
	auto rejected_content = conflict.step(Receive{1, AppendRequest{1, 1, 0, 0, 0, 0, {{1, 1, EntryKind::Command, "different"}}}});
	check(find<Fenced>(rejected_content) && !find<Send>(rejected_content), "live consensus fails closed on same-index same-term content conflict");

	RecoveredState exhausted = empty(1); exhausted.hard = HardState{1, 1, 4};
	for (Index index = 1; index <= 4; ++index) { exhausted.entries.push_back(Entry{index, 1, EntryKind::NoOp, {}}); }
	TestCore full_core(config(1), std::move(exhausted), limits); full_core.step(Start{});
	auto election = campaign(full_core, Tick{100, 100}); full_core.step(Persisted{find<Persist>(election)->token});
	auto unable_to_lead = full_core.step(Receive{2, VoteResponse{2, true}});
	check(full_core.role() == Role::Follower && full_core.last_index() == 4 && !find<Persist>(unable_to_lead),
		"exhausted control reserve cannot publish leadership or append beyond log bound");

	RecoveredState last_term = empty(1); last_term.hard = HardState{std::numeric_limits<Term>::max() - 1, std::nullopt, 0};
	TestCore term_core(config(1), std::move(last_term)); term_core.step(Start{});
	auto last_election = campaign(term_core, Tick{100, 100}); term_core.step(Persisted{find<Persist>(last_election)->token});
	auto last_noop = term_core.step(Receive{2, VoteResponse{std::numeric_limits<Term>::max(), true}});
	check(term_core.role() == Role::Leader && find<Persist>(last_noop), "final representable term may elect and append its no-op");
	term_core.step(Persisted{find<Persist>(last_noop)->token});
	auto step_down = term_core.step(Receive{2, AppendRequest{std::numeric_limits<Term>::max(), 900, 0, 0, 0, 0, {}}});
	check(term_core.role() == Role::Follower && !find<Fenced>(step_down), "maximum-term leader can step down without erasing its ballot");
	term_core.step(Tick{1000, 100});
	check(term_core.term() == std::numeric_limits<Term>::max() && term_core.role() == Role::Follower,
		"strict election terms cannot wrap after exhaustion");
}

void real_journal_integration() {
	auto directory = std::filesystem::current_path() / ".scratch" / ("consensus-journal-" + std::to_string(::getpid()));
	std::filesystem::create_directories(directory); ::chmod(directory.c_str(), 0700);
	struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{directory};
	std::vector<std::string> commands;
	{
		kronuz::journal::PosixIO io(directory, full_flush); kronuz::journal::Journal journal(io, 1024 * 1024);
		kronuz::journal::Identity identity{}; identity[0] = 'J'; journal.create(identity);
		journal.append_batch(encode_initialization(config(1, 1)));
		TestCore core(config(1, 1), empty(1, 1));
		std::optional<kronuz::journal::PreparedArtifact> application;
		std::deque<Action> actions;
		auto enqueue = [&](Actions next) { for (auto& action : next) { actions.push_back(std::move(action)); } };
		auto pump = [&] {
			while (!actions.empty()) {
				auto action = std::move(actions.front()); actions.pop_front();
				if (auto persist = std::get_if<Persist>(&action)) {
					journal.append_batch(encode_storage_batch(persist->batch));
					enqueue(core.step(Persisted{persist->token}));
				} else if (auto checkpoint = std::get_if<PersistCheckpoint>(&action)) {
					if (!application) { throw std::logic_error("missing immutable capture"); }
					auto sequence = journal.frontier().sequence;
					auto bytes = encode_checkpoint(checkpoint->state, sequence, application->descriptor());
					auto builder = journal.prepare_artifact();
					while (!bytes.empty()) {
						auto count = std::min(bytes.size(), std::size_t(64 * 1024)); builder.append_chunk(std::string_view(bytes).substr(0, count)); bytes.erase(0, count);
					}
					auto bundle = builder.finish(); journal.publish_checkpoint(bundle, std::array{*application}, sequence);
					// Simulate process death after durable publication but before
					// delivering the completion to the old protocol executor.
				} else if (auto committed = std::get_if<Committed>(&action)) {
					for (const auto& entry : committed->entries) { if (entry.kind == EntryKind::Command) { commands.push_back(entry.payload); } }
					enqueue(core.step(Applied{committed->entries.back().index}));
				} else if (std::holds_alternative<Fenced>(action)) { check(false, "real journal host unexpectedly fenced"); }
			}
		};
		enqueue(core.step(Start{})); enqueue(core.step(Tick{100, 100})); pump();
		enqueue(core.step(Propose{1, "durable command"})); pump();
		check(core.committed() == 2 && core.applied() == 2 && commands == std::vector<std::string>{"durable command"},
			"real POSIX journal establishes every consensus persistence completion");
		// Pin nonempty application state at A=2, then advance the live state
		// before publishing the older image and its retained command suffix.
		auto builder = journal.prepare_artifact(); builder.append_chunk("durable command"); application = builder.finish();
		enqueue(core.step(Propose{2, "after snapshot"})); pump();
		enqueue(core.step(LocalCheckpoint{3, 1, 2, 1, config(1, 1).cluster, config(1, 1).configuration})); pump();
		check(core.base_index() == 0 && core.applied() == 3 && core.busy(), "durable checkpoint cannot compact the old core without its completion");
	}
	{
		kronuz::journal::PosixIO io(directory, full_flush); kronuz::journal::Journal journal(io, 1024 * 1024);
		Recovery recovery(config(1, 1)); std::vector<std::string> restored_commands;
		auto frontier = journal.recover([&](auto sequence, std::string_view batch) { recovery.replay(sequence, batch); },
			[&](const auto& selected, auto& bundle, auto dependencies) {
				if (dependencies.size() != 1 || selected.dependencies.size() != 1) { throw std::runtime_error("checkpoint dependency count"); }
				std::string bytes(static_cast<std::size_t>(bundle.descriptor().length), '\0'); std::size_t offset = 0;
				while (offset < bytes.size()) { auto count = std::min(bytes.size() - offset, std::size_t(64 * 1024)); offset += bundle.read_at(offset, std::span<char>(bytes.data() + offset, count)); }
				auto decoded = decode_checkpoint(bytes, config(1, 1), selected.base_sequence, selected.dependencies[0]);
				recovery.restore(std::move(decoded.state), decoded.storage_sequence);
				std::string image(static_cast<std::size_t>(dependencies[0].descriptor().length), '\0');
				std::size_t read = 0;
				while (read < image.size()) { read += dependencies[0].read_at(read, std::span<char>(image.data() + read, image.size() - read)); }
				restored_commands.push_back(std::move(image));
			});
		auto state = recovery.finish(frontier.sequence);
		check(state.base_index == 2 && state.hard.commit_index == 3 && state.entries.size() == 1, "actual journal reopening reconstructs strict committed state");
		TestCore restored(config(1, 1), std::move(state)); auto committed = restored.step(Start{});
		auto delivery = find<Committed>(committed);
		check(delivery && delivery->entries.back().payload == "after snapshot", "restored application delivery includes only committed suffix command");
		if (delivery) {
			for (const auto& entry : delivery->entries) { if (entry.kind == EntryKind::Command) { restored_commands.push_back(entry.payload); } }
			restored.step(Applied{delivery->entries.back().index});
		}
		check(restored_commands == std::vector<std::string>{"durable command", "after snapshot"} && restored.applied() == 3,
			"crash between publication and completion restores nonempty application state and replays suffix exactly once");
	}
}

void real_store_integration() {
	auto directory = std::filesystem::current_path() / ".scratch" / ("consensus-store-" + std::to_string(::getpid()));
	std::filesystem::create_directories(directory); ::chmod(directory.c_str(), 0700);
	struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{directory};
	std::vector<std::string> commands;
	{
		kronuz::journal::PosixIO io(directory, full_flush); kronuz::journal::Store journal(io, {{16 * 1024 * 1024, 256}, {16 * 1024, 4}, {2 * 1024 * 1024 + 1024, 4}, 32}, 1024 * 1024);
		kronuz::journal::Identity identity{}; identity[0] = 'J'; journal.create(identity);
		while (!journal.inventory_step(1).complete) {}
		auto append = [&](kronuz::journal::AdmissionClass kind, std::string_view bytes) {
			auto reservation = journal.reserve_append(kind, bytes.size());
			if (!reservation) { throw std::runtime_error("unexpected Store pressure in integration fixture"); }
			journal.append(*reservation, bytes);
		};
		append(kronuz::journal::AdmissionClass::Control, encode_initialization(config(1, 1)));
		TestCore core(config(1, 1), empty(1, 1));
		std::optional<kronuz::journal::ArtifactDescriptor> application;
		std::optional<kronuz::journal::ReplacementId> replacement;
		std::deque<Action> actions;
		auto enqueue = [&](Actions next) { for (auto& action : next) { actions.push_back(std::move(action)); } };
		auto pump = [&] {
			while (!actions.empty()) {
				auto action = std::move(actions.front()); actions.pop_front();
				if (auto persist = std::get_if<Persist>(&action)) {
					auto kind = kronuz::journal::AdmissionClass::Control;
					if (persist->batch.log && std::any_of(persist->batch.log->entries.begin(), persist->batch.log->entries.end(), [](const Entry& entry) { return entry.kind == EntryKind::Command; })) { kind = kronuz::journal::AdmissionClass::Normal; }
					append(kind, encode_storage_batch(persist->batch));
					enqueue(core.step(Persisted{persist->token}));
				} else if (auto checkpoint = std::get_if<PersistCheckpoint>(&action)) {
					if (!application) { throw std::logic_error("missing immutable capture"); }
					auto sequence = journal.frontier().sequence;
					auto bytes = encode_checkpoint(checkpoint->state, sequence, *application);
					journal.begin_artifact(*replacement, kronuz::journal::ArtifactPart::Bundle);
					while (!bytes.empty()) {
						auto count = std::min(bytes.size(), std::size_t(64 * 1024)); journal.write_chunk(*replacement, std::string_view(bytes).substr(0, count)); bytes.erase(0, count);
					}
					journal.finish_artifact(*replacement); journal.publish(*replacement, sequence);
					// Simulate process death after durable publication but before
					// delivering the completion to the old protocol executor.
				} else if (auto committed = std::get_if<Committed>(&action)) {
					for (const auto& entry : committed->entries) { if (entry.kind == EntryKind::Command) { commands.push_back(entry.payload); } }
					enqueue(core.step(Applied{committed->entries.back().index}));
				} else if (std::holds_alternative<Fenced>(action)) { check(false, "real Store host unexpectedly fenced"); }
			}
		};
		enqueue(core.step(Start{})); enqueue(core.step(Tick{100, 100})); pump();
		enqueue(core.step(Propose{1, "durable command"})); pump();
		check(core.committed() == 2 && core.applied() == 2 && commands == std::vector<std::string>{"durable command"},
			"real POSIX Store establishes every consensus persistence completion");
		// Pin nonempty application state at A=2, then advance the live state
		// before publishing the older image and its retained command suffix.
		replacement = journal.reserve_replacement(1024, 1024 * 1024);
		if (!replacement) { throw std::runtime_error("checkpoint capacity unavailable"); }
		journal.begin_artifact(*replacement, kronuz::journal::ArtifactPart::Application); journal.write_chunk(*replacement, "durable command"); application = journal.finish_artifact(*replacement);
		enqueue(core.step(Propose{2, "after snapshot"})); pump();
		enqueue(core.step(LocalCheckpoint{3, 1, 2, 1, config(1, 1).cluster, config(1, 1).configuration})); pump();
		check(core.base_index() == 0 && core.applied() == 3 && core.busy(), "durable checkpoint cannot compact the old core without its completion");
	}
	{
		kronuz::journal::PosixIO io(directory, full_flush); kronuz::journal::Store journal(io, {{16 * 1024 * 1024, 256}, {16 * 1024, 4}, {2 * 1024 * 1024 + 1024, 4}, 32}, 1024 * 1024);
		Recovery recovery(config(1, 1)); std::vector<std::string> restored_commands;
		auto frontier = journal.recover([&](auto sequence, std::string_view batch) { recovery.replay(sequence, batch); },
			[&](const auto& selected, auto& bundle, auto dependencies) {
				if (dependencies.size() != 1 || selected.dependencies.size() != 1) { throw std::runtime_error("checkpoint dependency count"); }
				std::string bytes(static_cast<std::size_t>(bundle.descriptor().length), '\0'); std::size_t offset = 0;
				while (offset < bytes.size()) { auto count = std::min(bytes.size() - offset, std::size_t(64 * 1024)); offset += bundle.read_at(offset, std::span<char>(bytes.data() + offset, count)); }
				auto decoded = decode_checkpoint(bytes, config(1, 1), selected.base_sequence, selected.dependencies[0]);
				recovery.restore(std::move(decoded.state), decoded.storage_sequence);
				std::string image(static_cast<std::size_t>(dependencies[0].descriptor().length), '\0');
				std::size_t read = 0;
				while (read < image.size()) { read += dependencies[0].read_at(read, std::span<char>(image.data() + read, image.size() - read)); }
				restored_commands.push_back(std::move(image));
			});
		while (!journal.inventory_step(1).complete) {}
		auto state = recovery.finish(frontier.sequence);
		check(state.base_index == 2 && state.hard.commit_index == 3 && state.entries.size() == 1, "actual journal reopening reconstructs strict committed state");
		TestCore restored(config(1, 1), std::move(state)); auto committed = restored.step(Start{});
		auto delivery = find<Committed>(committed);
		check(delivery && delivery->entries.back().payload == "after snapshot", "restored application delivery includes only committed suffix command");
		if (delivery) {
			for (const auto& entry : delivery->entries) { if (entry.kind == EntryKind::Command) { restored_commands.push_back(entry.payload); } }
			restored.step(Applied{delivery->entries.back().index});
		}
		check(restored_commands == std::vector<std::string>{"durable command", "after snapshot"} && restored.applied() == 3,
			"crash between publication and completion restores nonempty application state and replays suffix exactly once");
	}
}

// Track C, D10: a voter restores its application image at a boundary at or below its
// applied cursor and replays its own log from there; hard state, role, and leader stay.
void repair_at_or_below_commit() {
	Network cluster(3); cluster.start(); cluster.elect(1);
	for (RequestId r = 1; r <= 6; ++r) { cluster.consume(1, cluster.host(1).core->step(Propose{r, "c" + std::to_string(r)})); cluster.pump(); }
	for (unsigned round = 0; round < 4; ++round) { cluster.tick(cluster.now + 10); cluster.pump(); }
	auto& follower = cluster.host(2);
	const auto reference = cluster.host(1).applied_commands;
	const Index applied = follower.core->applied();
	check(applied == cluster.host(1).core->committed() && reference.size() == 6, "repair setup: every command applied everywhere");
	auto term_at = [&](Index b) { return b == 0 ? Term{0} : follower.applied_entries.at(b - 1).term; };
	// Restore the image at every boundary in [base_index, applied]; the replay reaches the
	// same applied sequence, with the hard state and role unchanged.
	const auto hard = follower.core->durable_hard_state();
	std::size_t repaired = 0;
	for (Index b = follower.core->base_index(); b <= applied; ++b) {
		const Term term = term_at(b);
		follower.applied_entries.resize(b);
		follower.applied_commands.clear();
		for (const auto& e : follower.applied_entries) { if (e.kind == EntryKind::Command) { follower.applied_commands.push_back(e.payload); } }
		auto actions = follower.core->step(Repair{100 + b, {b, term}});
		auto done = find<RepairCompleted>(actions);
		check(done && done->boundary.index == b, "repair accepted at a boundary in [base_index, applied]");
		cluster.consume(2, std::move(actions));
		repaired += follower.applied_commands == reference && follower.core->applied() == applied;
		check(follower.core->durable_hard_state() == hard && follower.core->role() == Role::Follower, "repair changes no hard state or role");
	}
	check(repaired == applied - follower.core->base_index() + 1, "every repair replays to the undamaged applied sequence");
	auto reason = [](const Actions& actions) { auto r = find<Reject>(actions); return r ? std::optional<RejectReason>(r->reason) : std::nullopt; };
	check(reason(follower.core->step(Repair{200, {applied + 1, term_at(applied)}})) == RejectReason::InvalidRepair, "a boundary above commit is refused");
	check(reason(follower.core->step(Repair{201, {applied, term_at(applied) + 1}})) == RejectReason::InvalidRepair, "a boundary whose term differs is refused");
	check(reason(cluster.host(1).core->step(Repair{202, {applied, term_at(applied)}})) == RejectReason::LeaderMustTransfer, "a leader transfers before it repairs");
	// A capture from before the repair's epoch is rejected; one under the current epoch is not.
	const Index through = applied - 1;
	check(reason(follower.core->step(LocalCheckpoint{203, 7, through, term_at(through), config(2).cluster, config(2).configuration, 0})) == RejectReason::InvalidCheckpoint,
		"a capture from before the repair is rejected");
	auto published = follower.core->step(LocalCheckpoint{204, 7, through, term_at(through), config(2).cluster, config(2).configuration, follower.core->epoch()});
	auto checkpoint = find<PersistCheckpoint>(published);
	check(checkpoint != nullptr, "a capture under the current epoch publishes");
	if (checkpoint) { cluster.consume(2, follower.core->step(Persisted{checkpoint->token})); }
	check(follower.core->base_index() == through, "the checkpoint raised the base");
	check(reason(follower.core->step(Repair{205, {through - 1, term_at(through - 1)}})) == RejectReason::InvalidRepair, "a boundary below base_index is refused");
	check(reason(follower.core->step(Repair{207, {through, term_at(through) + 1}})) == RejectReason::InvalidRepair, "a boundary at base_index with another term is refused");
	// A delivery outstanding refuses a repair.
	follower.auto_apply = false;
	cluster.consume(1, cluster.host(1).core->step(Propose{7, "c7"})); cluster.pump();
	for (unsigned round = 0; round < 4; ++round) { cluster.tick(cluster.now + 10); cluster.pump(); }
	check(follower.applying.has_value(), "repair setup: a delivery outstanding");
	check(reason(follower.core->step(Repair{206, {through, term_at(through)}})) == RejectReason::Busy, "a repair waits for the outstanding delivery");
	check(follower.core->applied() < follower.core->committed() && reason(follower.core->step(Repair{208, {follower.core->applied(), term_at(follower.core->applied())}})) == RejectReason::Busy,
		"a repair while applied is below commit answers Busy");
	cluster.complete_apply(2); follower.auto_apply = true;
	// The voter keeps voting and following: a new leader commits, and the repaired voter applies it.
	cluster.isolated.insert(1);
	for (unsigned round = 0; round < 200; ++round) { cluster.tick(cluster.now + 10); cluster.pump(); }
	NodeId leader = 0;
	for (NodeId id : {NodeId(2), NodeId(3)}) { if (cluster.host(id).core->role() == Role::Leader) { leader = id; } }
	check(leader != 0, "the repaired voter takes part in electing a new leader");
	if (leader) {
		cluster.consume(leader, cluster.host(leader).core->step(Propose{8, "c8"})); cluster.pump();
		for (unsigned round = 0; round < 4; ++round) { cluster.tick(cluster.now + 10); cluster.pump(); }
		check(follower.applied_commands.back() == "c8" && cluster.host(3).applied_commands == follower.applied_commands, "after repair the voter applies what the group commits");
	}
	// The commit bound: a follower holding an appended entry it has not seen committed
	// refuses a repair at that boundary even when the term matches.
	{
		Network c(3); c.start(); c.elect(1);
		for (RequestId r = 500; r < 503; ++r) { c.consume(1, c.host(1).core->step(Propose{r, "k" + std::to_string(r)})); c.pump(); }
		auto& h = c.host(2);
		const Index commit = h.core->committed();
		check(commit > 0 && h.core->last_index() > commit && h.core->applied() == commit, "commit bound setup: an appended entry above commit");
		const Index last = h.core->last_index();
		const Term last_term = h.core->term();
		for (Index b = commit + 1; b <= last; ++b) {
			check(reason(h.core->step(Repair{510 + b, {b, last_term}})) == RejectReason::InvalidRepair, "a boundary above commit is refused");
		}
	}
	// The core refuses a repair while busy (a storage batch pending).
	{
		Network busy(3); busy.start(); busy.elect(1);
		auto& h = busy.host(2); h.auto_persist = false;
		busy.consume(1, busy.host(1).core->step(Propose{300, "b"})); busy.pump();
		check(h.pending.has_value() && reason(h.core->step(Repair{301, {0, 0}})) == RejectReason::Busy, "a busy core refuses a repair");
	}
	// Detection to repair (R22): a host whose application is damaged acknowledges what it
	// is delivered without applying it, then restores a member's image at the commit index.
	{
		Network d(3); d.start(); d.elect(1);
		for (RequestId r = 400; r < 404; ++r) { d.consume(1, d.host(1).core->step(Propose{r, "d" + std::to_string(r)})); d.pump(); }
		for (unsigned round = 0; round < 4; ++round) { d.tick(d.now + 10); d.pump(); }
		auto& damaged = d.host(3);
		damaged.applied_commands.resize(1);  // damaged after its first command; it applies nothing more
		damaged.auto_apply = false;
		d.consume(1, d.host(1).core->step(Propose{404, "d404"})); d.pump();
		for (unsigned round = 0; round < 4; ++round) { d.tick(d.now + 10); d.pump(); }
		while (damaged.applying) {  // acknowledged, not applied
			auto batch = std::move(*damaged.applying); damaged.applying.reset();
			d.consume(3, damaged.core->step(Applied{batch.entries.back().index}));
		}
		const Index commit = damaged.core->committed();
		damaged.applied_commands = d.host(1).applied_commands;  // a member's image at the commit index
		auto done = damaged.core->step(Repair{405, {commit, damaged.core->term()}});
		check(find<RepairCompleted>(done) != nullptr && damaged.core->applied() == commit, "a member's image at the commit index repairs a stalled voter");
		d.consume(3, std::move(done)); damaged.auto_apply = true;
		d.consume(1, d.host(1).core->step(Propose{406, "d406"})); d.pump();
		for (unsigned round = 0; round < 4; ++round) { d.tick(d.now + 10); d.pump(); }
		check(damaged.applied_commands == d.host(1).applied_commands, "the repaired voter applies what follows");
	}
	// Exactly at a nonzero base, and voting while the redelivery is outstanding, on whichever
	// of nodes 2 and 3 now follows.
	{
		const NodeId f = cluster.host(2).core->role() == Role::Leader ? 3 : 2, other = f == 2 ? 3 : 2;
		auto& v = cluster.host(f);
		auto term_of = [&](Index i) { return i == 0 ? Term{0} : v.applied_entries.at(i - 1).term; };
		const Index through = v.core->applied() - 1;
		if (through > v.core->base_index()) {
			auto cp = v.core->step(LocalCheckpoint{499, 9, through, term_of(through), config(f).cluster, config(f).configuration, v.core->epoch()});
			if (auto p = find<PersistCheckpoint>(cp)) { cluster.consume(f, v.core->step(Persisted{p->token})); }
		}
		const Index base = v.core->base_index();
		v.auto_apply = false;
		auto at_base = v.core->step(Repair{500, {base, term_of(base)}});
		check(base > 0 && find<RepairCompleted>(at_base) != nullptr, "a repair exactly at a nonzero base");
		cluster.consume(f, std::move(at_base));
		check(v.applying.has_value(), "the redelivery is outstanding");
		const Term t = std::max(v.core->term(), cluster.host(other).core->term()) + 1;
		// A transfer's request: the voter heard from its leader recently, so the guard (D7)
		// would ignore any other.
		cluster.consume(f, v.core->step(Receive{other, VoteRequest{t, cluster.host(other).core->last_index(), cluster.host(other).core->term(), true}}));
		if (v.pending) { cluster.complete_disk(f); }
		const auto& hard = v.core->durable_hard_state();
		check(hard.term == t && hard.voted_for == other, "a voter votes while its redelivery is outstanding");
		cluster.network.clear();
		while (v.applying) { cluster.complete_apply(f); }
		v.auto_apply = true;
	}
	std::cout << "repair: " << repaired << " boundaries\n";
}

void reordered_crash_schedules(std::size_t voters, std::uint64_t seed) {
	Network cluster(voters); cluster.start(); std::mt19937_64 random(seed);
	auto consistent_prefixes = [&] {
		for (const auto& [left_id, left] : cluster.hosts) {
			for (const auto& [right_id, right] : cluster.hosts) {
				auto common = std::min(left->applied_commands.size(), right->applied_commands.size());
				check(std::equal(left->applied_commands.begin(), left->applied_commands.begin() + static_cast<std::ptrdiff_t>(common), right->applied_commands.begin()),
					"reordered/crash schedule preserves one applied command prefix");
			}
		}
	};
	for (unsigned iteration = 0; iteration < 1000; ++iteration) {
		cluster.tick(cluster.now + 1 + random() % 8);
		if (iteration % 200 == 0) { cluster.isolated.clear(); }
		if (random() % 31 == 0) {
			auto id = 1 + random() % voters;
			if (!cluster.isolated.erase(id)) { cluster.isolated.insert(id); }
		}
		if (random() % 83 == 0) {
			auto id = 1 + random() % voters; auto& host = cluster.host(id); host.restart();
			cluster.consume(id, host.core->step(Tick{cluster.now, 100 + 20 * (id - 1)}));
			cluster.consume(id, host.core->step(Start{}));
		}
		if (random() % 7 == 0) {
			auto id = 1 + random() % voters;
			cluster.consume(id, cluster.host(id).core->step(Propose{iteration + 1, std::to_string(seed) + ":" + std::to_string(iteration)}));
		}
		unsigned deliveries = static_cast<unsigned>(random() % 4);
		while (deliveries-- && !cluster.network.empty()) {
			auto position = cluster.network.begin() + static_cast<std::ptrdiff_t>(random() % cluster.network.size());
			auto envelope = std::move(*position); cluster.network.erase(position);
			if (cluster.isolated.contains(envelope.from) || cluster.isolated.contains(envelope.to) || random() % 5 == 0) { continue; }
			if (random() % 10 == 0) { cluster.network.push_back(envelope); }
			cluster.consume(envelope.to, cluster.host(envelope.to).core->step(Receive{envelope.from, std::move(envelope.message)}));
		}
		while (cluster.network.size() > 2048) { cluster.network.pop_front(); } // Bounded lossy transport model.
		if (iteration % 10 == 0) { consistent_prefixes(); }
	}
	cluster.isolated.clear();
	for (unsigned round = 0; round < 40; ++round) { cluster.tick(cluster.now + 10); cluster.pump(); }
	consistent_prefixes();
	NodeId leader = 0;
	for (const auto& [id, host] : cluster.hosts) { if (host->core->role() == Role::Leader) { leader = id; } }
	check(leader != 0, "healed reordered/crash schedule elects a leader");
	if (leader) {
		cluster.consume(leader, cluster.host(leader).core->step(Propose{2000, "after healing"})); cluster.pump();
		for (unsigned round = 0; round < 4; ++round) { cluster.tick(cluster.now + 10); cluster.pump(); }
		for (const auto& [id, host] : cluster.hosts) {
			check(!host->applied_commands.empty() && host->applied_commands.back() == "after healing", "healed voters converge and apply a new command");
		}
	}
	std::cout << "reordered schedule: voters=" << voters << ", seed=" << seed << '\n';
}
} // namespace

void event_admission_plans() {
	using kronuz::journal::AdmissionClass;
	auto tick = plan_event(Tick{100, 100}, false);
	check(tick.count == 3 && tick.appends[0].encoded_bytes == 34 && tick.appends[1].encoded_bytes == 43 && tick.appends[2].encoded_bytes == 34, "campaign admission owns its complete three-write continuation");
	check(plan_event(Tick{100, 100}, true).count == 0, "time updates during persistence require no new pack");
	auto proposal = plan_event(Propose{1, ""}, false);
	check(proposal.count == 2 && proposal.appends[0].kind == AdmissionClass::Normal && proposal.appends[1].kind == AdmissionClass::Control, "empty commands preserve normal/control classification");
	AppendRequest request{1, 1, 0, 0, 0, 0, {}};
	for (unsigned i = 0; i < 256; ++i) { request.entries.push_back({i + 1, 1, EntryKind::NoOp, ""}); }
	auto noop = plan_event(Receive{2, request}, false);
	check(noop.count == 1 && noop.appends[0].kind == AdmissionClass::Control && noop.appends[0].encoded_bytes == 5422, "maximum no-op RPC uses checked protected framing bound");
	request.entries[0].kind = EntryKind::Command;
	check(plan_event(Receive{2, request}, false).appends[0].kind == AdmissionClass::Normal, "any command moves the entire atomic RPC to normal admission");
	request.entries.push_back({257, 1, EntryKind::NoOp, ""});
	check(throws([&] { plan_event(Receive{2, request}, true); }), "busy admission still rejects oversized typed RPCs");
	check(throws([] { plan_event(Persisted{1}, false); }) && throws([] { plan_event(LocalCheckpoint{1, 1, 1, 1, {}, {}}, false); }), "external persistence completions and raw checkpoint requests reject explicitly");
	check(plan_event(Start{}, false).count == 0 && plan_event(Read{1}, false).count == 0, "nonpersistent events do not charge a storage pack");
	for (Message message : {Message{VoteResponse{9, false}}, Message{AppendRequest{9, 1, 0, 0, 0, 0, {}}}}) {
		TestCore core(config(1), empty(1)); core.step(Start{});
		auto event = Receive{2, message}; auto plan = plan_event(event, false);
		auto actions = core.step(event); auto persist = find<Persist>(actions);
		check(persist && plan.count > 0 && storage_batch_size(persist->batch) <= plan.appends[0].encoded_bytes, "higher-term hard-state writes fit response and empty-append plans");
	}
	for (auto kind : {EntryKind::NoOp, static_cast<EntryKind>(99)}) {
		AppendRequest malformed{1, 1, 0, 0, 0, 0, {{1, 1, kind, "payload"}}};
		check(throws([&] { plan_event(Receive{2, malformed}, true); }), "busy malformed no-op and unknown-kind RPCs reject before admission");
	}
	Limits small; small.command_bytes = 4; small.rpc_bytes = 5;
	AppendRequest aggregate{1, 1, 0, 0, 0, 0, {{1, 1, EntryKind::Command, "four"}, {2, 1, EntryKind::Command, "four"}}};
	check(throws([&] { plan_event(Receive{2, aggregate}, false, small); }), "aggregate RPC payload bounds reject before planning");
}

void storage_footprint_plans() {
	using namespace kronuz::consensus;
	for (bool hard : {false, true}) {
		for (bool log : {false, true}) {
			for (unsigned count : {0u, 1u, 256u}) {
				if (!log && count) { continue; }
				StorageBatch batch;
				if (hard) { batch.hard = HardState{3, 1, 0}; }
				if (log) {
					batch.log = LogMutation{1, {}};
					for (unsigned i = 0; i < count; ++i) { batch.log->entries.push_back({i + 1, 3, EntryKind::Command, std::string(i % 7, 'x')}); }
				}
				check(storage_batch_size(batch) == encode_storage_batch(batch).size(), "planned storage footprint equals actual mixed-payload encoding");
			}
		}
	}
	check(storage_batch_size(true, false) == 34 && storage_batch_size(false, true, 1) == 43, "control continuation framing bounds match codec");
	check(throws([] { storage_batch_size(false, false, 1); }) && throws([] { storage_batch_size(false, true, 0, 1); }), "invalid planning shapes reject without IO");
	check(throws([] { storage_batch_size(true, true, 1, std::numeric_limits<std::size_t>::max()); }), "payload aggregate overflow rejects without allocation");
	if constexpr (sizeof(std::size_t) > sizeof(std::uint32_t)) {
		check(throws([] { storage_batch_size(false, true, static_cast<std::size_t>(std::numeric_limits<std::uint32_t>::max()) + 1); }), "entry count beyond wire representation rejects");
	}
}

void recovered_delivery_byte_bound() {
	for (std::size_t payload : {std::size_t{8192}, std::size_t{4096}, std::size_t{4095}}) {
		Limits narrow;
		narrow.command_bytes = narrow.rpc_bytes = 4096;
		validate_limits(narrow);
		auto state = empty(1);
		state.hard = {1, {}, 3};
		state.entries = {{1, 1, EntryKind::Command, std::string(payload, 'x')},
			{2, 1, EntryKind::Command, {}}, {3, 1, EntryKind::Command, "y"}};
		Core core(state.configuration, state, narrow);
		auto actions = core.step(Start{});
		auto delivery = find<Committed>(actions);
		const std::size_t expected = payload > narrow.rpc_bytes ? 1 : payload == narrow.rpc_bytes ? 2 : 3;
		check(delivery && delivery->first == 1 && delivery->entries.size() == expected,
			"recovered delivery emits an oversized historical entry alone");
		if (!delivery) { continue; }
		auto through = delivery->entries.back().index;
		if (through < 3) {
			auto next = core.step(Applied{through});
			auto remaining = find<Committed>(next);
			check(remaining && remaining->first == through + 1 && remaining->entries.back().index == 3,
				"the following delivery preserves all remaining entries");
		}
	}
}
