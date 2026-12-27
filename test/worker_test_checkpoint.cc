// Worker's local checkpoints: crash and progress, protocol timers, cancellation, retained funding, repair, faults and format recovery
#include "worker_test_support.h"

using namespace worker_test_detail;

void checkpoint_crash_and_progress() {
	auto directory = std::filesystem::current_path() / ".scratch" / ("worker-checkpoint-" + std::to_string(::getpid()));
	std::filesystem::create_directories(directory); ::chmod(directory.c_str(), 0700);
	struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{directory};
	auto quota = kronuz::journal::AdmissionLimits{{256 * 1024, 512}, {16 * 1024, 3}, {128 * 1024, 4}, 8, 3};
	std::vector<std::string> expected_suffix;
	Index committed = 0;
	{
		FaultIO io(directory); Worker worker(io, configuration(), quota, limits(), compact, {1, 128});
		kronuz::journal::Identity identity{}; identity[0] = 'S'; worker.create(identity);
		while (!worker.ready()) { worker.run_one({100, 100}); }
		std::map<RequestId, std::string> requested; std::map<Index, std::string> placed;
		Index held_application = 0; bool published_notice = false;
		auto drain = [&] {
			for (const auto& action : worker.take_actions()) {
				if (auto proposal = std::get_if<ProposalPlaced>(&action)) { placed[proposal->index] = requested.at(proposal->request); }
				if (auto batch = std::get_if<Committed>(&action)) {
					if (batch->entries.back().index == 3) { held_application = 3; }
					else { worker.applied({batch->entries.back().index}); }
				}
				published_notice |= std::holds_alternative<CheckpointPublished>(action);
			}
		};
		auto pump = [&] { worker.run_one({100, 100}); drain(); };
		auto submit = [&](Event event) {
			for (unsigned turn = 0; turn < 100; ++turn) { auto result = worker.try_submit(event); if (result != SubmitResult::Busy) { check(result == SubmitResult::Accepted, "checkpoint fixture admits foreground work"); return; } pump(); }
			check(false, "checkpoint fixture admission stalled");
		};
		submit(Start{}); submit(Tick{100, 100});
		for (unsigned turn = 0; turn < 100 && worker.applied_index() < 1; ++turn) { pump(); }
		requested[1] = "before"; submit(Propose{1, requested[1]});
		for (unsigned turn = 0; turn < 100 && worker.applied_index() < 2; ++turn) { pump(); }
		check(worker.applied_index() == 2, "checkpoint capture starts from nonempty applied state");
		auto id = worker.reserve_checkpoint(64 * 1024); check(id.has_value(), "whole replacement is reserved before immutable capture"); if (!id) { return; }
		worker.attach_capture(*id, {90, 2, 1});
		check(worker.offer_application_chunk(*id, "before", true) == SubmitResult::Accepted, "bounded final capture chunk is accepted");
		unsigned scans_at_freeze = 0; bool applied_during_freeze = false; unsigned proposals = 0;
		for (unsigned turn = 0; turn < 300 && !worker.storage_frontier().checkpoint; ++turn) {
			auto request = RequestId{10} + proposals; requested[request] = "after-" + std::to_string(proposals);
			if (worker.try_submit(Propose{request, requested[request]}) == SubmitResult::Accepted) { ++proposals; }
			pump();
			if (io.artifacts == 2 && !applied_during_freeze) {
				scans_at_freeze = io.scans;
				if (held_application) { worker.applied({held_application}); applied_during_freeze = worker.applied_index() == held_application; }
			}
		}
		check(worker.storage_frontier().checkpoint.has_value() && proposals > 0 && !worker.fenced(), "continuous proposals cannot prevent checkpoint cutover and publication");
		check(applied_during_freeze && worker.applied_index() >= 3, "application completion is preserved during frozen bundle preparation");
		check(io.scans >= scans_at_freeze + 3, "reclamation continues through frozen bundle preparation and publication");
		check(worker.cancel_checkpoint(*id) == CancelResult::TooLate, "publication cannot be canceled after Core owns persistence");
		check(worker.base_index() == 0 && !published_notice, "durable publication does not invent its Core completion");
		committed = worker.committed();
		for (const auto& [index, command] : placed) { if (index > 2 && index <= committed) { expected_suffix.push_back(command); } }
		// Close after Store publication, before delivering its held Persisted.
	}
	{
		FaultIO io(directory); Worker worker(io, configuration(), quota, limits(), compact);
		std::string image;
		worker.recover([&](auto& reader) { image.resize(static_cast<std::size_t>(reader.descriptor().length)); reader.read_at(0, std::span<char>(image.data(), image.size())); });
		while (!worker.ready()) { worker.run_one({100, 100}); }
		check(image == "before" && worker.base_index() == 2 && worker.committed() == committed, "lost publication completion restores exact application image and committed boundary");
		worker.try_submit(Start{}); std::vector<std::string> suffix;
		for (unsigned turn = 0; turn < 100 && worker.applied_index() < committed; ++turn) {
			for (const auto& action : worker.take_actions()) { if (auto batch = std::get_if<Committed>(&action)) { for (const auto& entry : batch->entries) { if (entry.kind == EntryKind::Command) { suffix.push_back(entry.payload); } } worker.applied({batch->entries.back().index}); } }
			worker.run_one({100, 100});
		}
		check(!expected_suffix.empty() && suffix == expected_suffix && worker.applied_index() == committed, "recovery applies only the committed suffix above the immutable capture");
	}
}
void preparation_preserves_protocol_timers() {
	auto directory = std::filesystem::current_path() / ".scratch" / ("worker-timers-" + std::to_string(::getpid()));
	std::filesystem::create_directories(directory); ::chmod(directory.c_str(), 0700);
	struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{directory};
	FaultIO io(directory); auto fixed = configuration(); fixed.voters = {1, 2, 3};
	Worker worker(io, fixed, {{256 * 1024, 512}, {16 * 1024, 3}, {64 * 1024, 4}, 8, 3}, limits(), compact, {4, 128});
	kronuz::journal::Identity identity{}; identity[0] = 'T'; worker.create(identity); while (!worker.ready()) { worker.run_one({100, 100}); }
	std::map<NodeId, Receive> responses; unsigned sends = 0;
	auto drain = [&] {
		for (const auto& action : worker.take_actions()) {
			if (auto batch = std::get_if<Committed>(&action)) { worker.applied({batch->entries.back().index}); }
			if (auto send = std::get_if<Send>(&action)) {
				if (auto pre = std::get_if<PreVoteRequest>(&send->message)) { responses.insert_or_assign(send->peer, Receive{send->peer, PreVoteResponse{pre->term - 1, pre->term, true}}); }
				if (auto vote = std::get_if<VoteRequest>(&send->message)) { responses.insert_or_assign(send->peer, Receive{send->peer, VoteResponse{vote->term, true}}); }
				if (auto append = std::get_if<AppendRequest>(&send->message)) {
					++sends; auto matched = append->previous + append->entries.size();
					responses.insert_or_assign(send->peer, Receive{send->peer, AppendResponse{append->term, append->rpc, true, matched, matched + 1, append->read_probe}});
				}
			}
		}
	};
	auto respond = [&] { if (!responses.empty()) { auto next = responses.begin(); if (worker.try_submit(next->second) == SubmitResult::Accepted) { responses.erase(next); } } };
	worker.try_submit(Start{}); worker.try_submit(Tick{100, 100});
	for (unsigned turn = 0; turn < 100 && worker.applied_index() < 1; ++turn) { respond(); worker.run_one({100, 100}); drain(); }
	check(worker.role() == Role::Leader && worker.applied_index() == 1, "timer fixture elects a three-voter leader with correlated peer replies");
	responses.clear(); sends = 0; auto scans = io.scans; auto used = worker.accounting()->used;
	auto id = worker.reserve_checkpoint(4096); if (!id) { check(false, "timer fixture replacement unavailable"); return; }
	worker.attach_capture(*id, {20, 1, 1}); unsigned chunks = 0;
	for (unsigned turn = 0; turn < 60; ++turn) {
		if (worker.offer_application_chunk(*id, "part") == SubmitResult::Accepted) { ++chunks; }
		respond(); worker.run_one({200 + 20 * turn, 100}); drain();
	}
	check(sends >= 4 && !worker.fenced(), "continuously runnable preparation preserves heartbeat and retry timer service before sealing");
	check(chunks >= 4 && io.scans >= scans + 4, "timer service cannot starve preparation or reclamation");
	check(worker.cancel_checkpoint(*id) == CancelResult::Canceled && worker.accounting()->used.logical_bytes > used.logical_bytes, "unfinished streamed capture cancels with actual staged bytes charged");
}
void maintenance_preserves_protocol_timers() {
	for (bool drain_before : {false, true}) {
	auto directory = std::filesystem::current_path() / ".scratch" / ("worker-maintenance-timers-" + std::to_string(::getpid()) + "-" + std::to_string(drain_before));
	std::filesystem::create_directories(directory); ::chmod(directory.c_str(), 0700);
	struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{directory};
	FaultIO io(directory); auto fixed = configuration(); fixed.voters = {1, 2, 3};
	auto bounded_reads = limits(); bounded_reads.reads = 1;
	Worker worker(io, fixed, {{256 * 1024, 512}, {16 * 1024, 3}, {64 * 1024, 4}, 8, 3}, bounded_reads, compact, {1, 128});
	kronuz::journal::Identity identity{}; identity[0] = 'T'; worker.create(identity); while (!worker.ready()) { worker.run_one({100, 100}); }
	std::map<NodeId, Receive> responses; unsigned sends = 0;
	auto drain = [&] {
		for (const auto& action : worker.take_actions()) {
			if (auto batch = std::get_if<Committed>(&action)) { worker.applied({batch->entries.back().index}); }
			if (auto send = std::get_if<Send>(&action)) {
				if (auto pre = std::get_if<PreVoteRequest>(&send->message)) { responses.insert_or_assign(send->peer, Receive{send->peer, PreVoteResponse{pre->term - 1, pre->term, true}}); }
				if (auto vote = std::get_if<VoteRequest>(&send->message)) { responses.insert_or_assign(send->peer, Receive{send->peer, VoteResponse{vote->term, true}}); }
				if (auto append = std::get_if<AppendRequest>(&send->message)) {
					++sends; auto matched = append->previous + append->entries.size();
					responses.insert_or_assign(send->peer, Receive{send->peer, AppendResponse{append->term, append->rpc, true, matched, matched + 1, append->read_probe}});
				}
			}
		}
	};
	auto respond = [&] { if (!responses.empty()) { auto next = responses.begin(); if (worker.try_submit(next->second) == SubmitResult::Accepted) { responses.erase(next); } } };
	worker.try_submit(Start{}); worker.try_submit(Tick{100, 100});
	for (unsigned turn = 0; turn < 100 && worker.applied_index() < 1; ++turn) { respond(); worker.run_one({100, 100}); drain(); }
	check(worker.role() == Role::Leader && worker.applied_index() == 1, "timer fixture elects a three-voter leader with correlated peer replies");
	responses.clear(); sends = 0; unsigned reads = 0; auto scans = io.scans;
	for (unsigned turn = 0; turn < 80; ++turn) {
		if (worker.try_submit(Read{100 + reads}) == SubmitResult::Accepted) { ++reads; }
		if (drain_before) { drain(); }
		worker.run_one({200 + 20 * turn, 100}); drain();
	}
	check(sends >= 4 && reads >= 8 && io.scans >= scans + 4 && !worker.fenced(), "mandatory maintenance preserves timer retries and ordinary admission under saturated reads");
	}
}

void checkpoint_cancellation_and_completion() {
	auto directory = std::filesystem::current_path() / ".scratch" / ("worker-cancel-" + std::to_string(::getpid()));
	std::filesystem::create_directories(directory); ::chmod(directory.c_str(), 0700);
	struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{directory};
	FaultIO io(directory); Worker worker(io, configuration(), {{256 * 1024, 512}, {16 * 1024, 3}, {64 * 1024, 4}, 8, 3}, limits(), compact);
	start_single(worker, 'C');
	auto id = worker.reserve_checkpoint(16); if (!id) { check(false, "cancellation fixture reservation"); return; }
	check(worker.cancel_checkpoint(*id) == CancelResult::Canceled && worker.cancel_checkpoint(*id) == CancelResult::Stale, "unstarted cancellation refunds once and invalidates its session token");
	check(throws([&] { worker.attach_capture(*id, {1, 1, 1}); }), "stale checkpoint token cannot attach a new capture");
	id = worker.reserve_checkpoint(16); worker.attach_capture(*id, {2, 1, 1});
	{
		Worker other(io, configuration(), {{256 * 1024, 512}, {16 * 1024, 3}, {64 * 1024, 4}, 8, 3}, limits(), compact);
		check(throws([&] { other.attach_capture(*id, {2, 1, 1}); }) && other.cancel_checkpoint(*id) == CancelResult::Stale, "foreign checkpoint token rejects before unopened storage changes");
	}
	check(throws([&] { worker.attach_capture(*id, {3, 1, 1}); }), "capture metadata attaches exactly once");
	check(throws([&] { worker.offer_application_chunk(*id, std::string(65537, 'x')); }) && throws([&] { worker.offer_application_chunk(*id, std::string(17, 'x')); }), "chunk and aggregate capture bounds reject before staging");
	check(worker.offer_application_chunk(*id, "part") == SubmitResult::Accepted && worker.offer_application_chunk(*id, "next") == SubmitResult::Busy, "one copied chunk mailbox applies bounded backpressure");
	bool final = false;
	for (unsigned turn = 0; turn < 100 && !final; ++turn) { worker.run_one({100, 100}); worker.take_actions(); final = worker.offer_application_chunk(*id, "", true) == SubmitResult::Accepted; }
	check(final && throws([&] { worker.offer_application_chunk(*id, "late"); }), "final marker closes the capture stream immediately");
	auto before = worker.accounting()->used;
	check(worker.cancel_checkpoint(*id) == CancelResult::Canceled && worker.accounting()->used.logical_bytes == before.logical_bytes + 72, "partial streaming cancellation charges the written header and payload");
	for (unsigned turn = 0; turn < 100 && worker.accounting()->used != before; ++turn) { worker.run_one({100, 100}); worker.take_actions(); }
	check(worker.accounting()->used == before, "durable GC alone credits canceled artifact bytes");
	id = worker.reserve_checkpoint(16); worker.attach_capture(*id, {4, 1, 1}); worker.offer_application_chunk(*id, "image", true);
	auto synced = io.directory_syncs;
	for (unsigned turn = 0; turn < 100 && io.directory_syncs == synced; ++turn) { worker.run_one({100, 100}); worker.take_actions(); }
	check(io.directory_syncs > synced && worker.cancel_checkpoint(*id) == CancelResult::Canceled, "sealed capture remains cancelable before Core checkpoint persistence");
	id = worker.reserve_checkpoint(16); worker.attach_capture(*id, {5, 1, 2}); worker.offer_application_chunk(*id, "invalid", true);
	bool rejected = false;
	for (unsigned turn = 0; turn < 100 && !rejected; ++turn) {
		worker.run_one({100, 100}); for (const auto& action : worker.take_actions()) { if (auto reject = std::get_if<Reject>(&action)) { rejected |= reject->request == 5 && reject->reason == RejectReason::InvalidCheckpoint; } }
	}
	check(rejected && worker.cancel_checkpoint(*id) == CancelResult::Stale && !worker.fenced(), "invalid Core capture cancels its replacement and clears cutover debt");
	id = worker.reserve_checkpoint(16); worker.attach_capture(*id, {6, 1, 1}); worker.offer_application_chunk(*id, "", true);
	unsigned published = 0;
	for (unsigned turn = 0; turn < 100 && !published; ++turn) {
		worker.run_one({100, 100}); for (const auto& action : worker.take_actions()) { published += std::holds_alternative<CheckpointPublished>(action); }
	}
	check(published == 1 && worker.base_index() == 1 && worker.cancel_checkpoint(*id) == CancelResult::Stale, "matching persistence completion publishes and compacts exactly once");
	SubmitResult read = SubmitResult::Busy;
	for (unsigned turn = 0; turn < 100 && read == SubmitResult::Busy; ++turn) { read = worker.try_submit(Read{30}); if (read == SubmitResult::Busy) { worker.run_one({100, 100}); worker.take_actions(); } }
	check(read == SubmitResult::Accepted && !worker.fenced(), "completed checkpoint releases debt and allows new ordinary work");
	SubmitResult proposal = SubmitResult::Busy;
	for (unsigned turn = 0; turn < 100 && proposal == SubmitResult::Busy; ++turn) {
		worker.run_one({100, 100}); worker.take_actions(); proposal = worker.try_submit(Propose{31, "after checkpoint"});
	}
	bool committed = false;
	for (unsigned turn = 0; turn < 100 && worker.applied_index() < 2; ++turn) {
		worker.run_one({100, 100});
		for (const auto& action : worker.take_actions()) {
			if (auto batch = std::get_if<Committed>(&action)) {
				committed |= batch->entries.back().payload == "after checkpoint";
				worker.applied({batch->entries.back().index});
			}
		}
	}
	check(proposal == SubmitResult::Accepted && committed && worker.committed() == 2 && worker.applied_index() == 2 && !worker.fenced(), "first proposal in the replacement generation persists, commits, and applies");
}
void retained_checkpoint_funding() {
	auto directory = std::filesystem::current_path() / ".scratch" / ("worker-retained-funding-" + std::to_string(::getpid()));
	std::filesystem::create_directories(directory); ::chmod(directory.c_str(), 0700);
	struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{directory};
	for (unsigned mode : {0u, 1u, 2u, 3u, 4u, 5u, 6u, 7u, 8u, 9u, 10u, 11u, 12u, 13u}) {
		// 13: mode 12's incoming install, its cutover's funding refused by the quota (it grows at 24000).
		bool rejected = mode >= 3 && mode <= 7, pressure = mode == 1 || rejected, growing = mode == 2, historical = mode == 12 || mode == 13;
		auto path = directory / std::to_string(mode); std::filesystem::create_directories(path); ::chmod(path.c_str(), 0700);
		FaultIO io(path);
		auto fixed = configuration(); if (growing || (mode >= 5 && mode <= 7) || historical) { fixed.voters = {1, 2, 3}; }
		kronuz::journal::AdmissionLimits quota{{512 * 1024, 4096}, {16 * 1024, 3}, {pressure ? 12000u : mode == 13 ? 14000u : 128 * 1024u, 4}, 8, 3};
		{
			kronuz::journal::Store store(io, quota, 65536); Identity identity{}; identity[0] = 'F'; store.create(identity);
			while (!store.inventory_step(1).complete) {}
			std::optional<Membership> founding;
			if (growing) { founding = fixed_membership(fixed); founding->limits = limits(); founding->limits->log_bytes = 16384; }
			auto initialization = encode_initialization(fixed, founding);
			auto initial = store.reserve_append(kronuz::journal::AdmissionClass::Control, initialization.size());
			check(bool(initial), "funding fixture reserves initialization"); if (!initial) { continue; } store.append(*initial, initialization);
			std::vector<Entry> entries{{1, 1, EntryKind::NoOp, {}}};
			for (Index index = 2; index <= 9; ++index) { entries.push_back({index, 1, EntryKind::Command, std::string(1024, 'x')}); }
			auto encoded = encode_storage_batch({HardState{1, {}, historical ? 0u : 9u}, LogMutation{1, std::move(entries)}});
			auto append = store.reserve_append(kronuz::journal::AdmissionClass::Control, encoded.size());
			check(bool(append), "funding fixture reserves historical batch"); if (!append) { continue; } store.append(*append, encoded);
			if (historical) {
				std::vector<Entry> extra;
				for (Index index = 10; index <= 13; ++index) { extra.push_back({index, 1, EntryKind::Command, std::string(1024, 'x')}); }
				auto tail = encode_storage_batch({std::nullopt, LogMutation{10, std::move(extra)}});
				auto permit = store.reserve_append(kronuz::journal::AdmissionClass::Control, tail.size());
				check(bool(permit), "incoming funding fixture reserves additional historical suffix");
				if (!permit) { continue; } store.append(*permit, tail);
			}
		}
		auto narrow = limits(); narrow.command_bytes = 64; narrow.log_entries = 4; narrow.control_entries = 1;
		if (mode >= 8 && mode <= 11) {
			narrow = limits(); narrow.command_bytes = 2048; narrow.rpc_bytes = 4096; narrow.log_bytes = 16384;
			if (mode == 8) { narrow.command_bytes = 64; }
			if (mode == 9) { narrow.rpc_bytes = 2048; }
			if (mode == 10) { narrow.log_bytes = 4096; }
			if (mode == 11) { narrow.log_entries = 4; narrow.control_entries = 1; }
		}
		WorkerLimits scheduling; scheduling.retained = {2048, 16384, 64, 8192, 16};
		{
		Worker worker(io, fixed, quota, narrow, compact, scheduling, SnapshotLimits{7, 100000});
		worker.recover([](auto&) {});
		for (unsigned turn = 0; turn < 100 && !worker.ready(); ++turn) { worker.run_one({0, 100}); }
		check(worker.ready(), "lowered-limit worker replays historical storage batches");
		worker.try_submit(Start{});
		auto delivered = historical ? 0u : 9u;
		for (unsigned turn = 0; turn < 100 && worker.applied_index() < delivered; ++turn) {
			worker.run_one({0, 100});
			for (const auto& action : worker.take_actions()) { if (auto batch = std::get_if<Committed>(&action)) { worker.applied({batch->entries.back().index}); } }
		}
		check(worker.applied_index() == delivered, "historical entries reach the application before capture");
		if ((mode >= 5 && mode <= 7) || historical) {
			SnapshotContext context{2, mode == 7 ? 2u : 1u, 71, 17,
				{fixed.cluster, fixed.configuration, 7, 1, 1, 5, kronuz::journal::crc32c("image")}};
			auto incoming = worker.reserve_snapshot(context);
			check(bool(incoming), "pressure rejection reserves incoming candidate");
			if (!incoming) { continue; }
			bool sent = false; Token eof = 0;
			for (unsigned turn = 0; turn < 1000 && !eof; ++turn) {
				if (!sent) { sent = worker.offer_snapshot_chunk(*incoming, 0, "image", true).result == SubmitResult::Accepted; }
				worker.run_one({0, 100}); worker.take_actions();
				if (auto view = worker.validation_chunk()) {
					if (view->verified_eof) { eof = view->chunk; }
					worker.consume_validation(*incoming, view->chunk);
				}
			}
			check(eof && worker.validation_succeeded(*incoming, eof) == ValidationAck::Accepted,
				"pressure rejection validates complete incoming image");
			if (mode == 5) {
				Receive newer{2, AppendRequest{2, 72, 9, 1, 9, 0, {}}};
				bool submitted = false;
				for (unsigned turn = 0; turn < 1000 && (!submitted || worker.busy() || worker.term() != 2); ++turn) {
					if (!submitted) { submitted = worker.try_submit(newer) == SubmitResult::Accepted; }
					worker.run_one({0, 100}); worker.take_actions();
				}
				check(submitted && worker.term() == 2 && !worker.busy(), "stale incoming fixture advances durable term");
			}
			auto before = worker.storage_frontier();
			check(worker.request_install(*incoming) == SubmitResult::Accepted, "pressure rejection admits installation");
			if (mode == 13) {
				// A refused step moves nothing: the cutover retries under Pressure, its position still.
				std::optional<std::uint64_t> refused_at; unsigned refusals = 0; bool still = true;
				for (unsigned turn = 0; turn < 1000 && !worker.fenced(); ++turn) {
					const auto turned = worker.run_one({0, 100}); worker.take_actions();
					if (turned == TurnResult::Pressure) { ++refusals; if (!refused_at) { refused_at = worker.snapshot_position(*incoming); } }
					if (refused_at) { still &= worker.snapshot_position(*incoming) == refused_at; }
					check(!worker.take_snapshot_result(), "a refused cutover ends nothing");
				}
				std::cerr << "refused cutover: " << refusals << " refusals, position " << (refused_at ? std::to_string(*refused_at) : "-") << "\n";
				check(refusals >= 100 && refused_at && *refused_at && still && !worker.fenced(), "a cutover refused under quota does not move the install's position: " + std::to_string(refusals) + " refusals");
				worker.close();
				for (unsigned turn = 0; turn < 1000 && !worker.drained(); ++turn) { worker.run_one({0, 100}); worker.take_actions(); }
				check(worker.drained(), "a refused incoming cutover drains");
				continue;
			}
			std::optional<SnapshotResult> result;
			for (unsigned turn = 0; turn < 1000 && !result && !worker.fenced(); ++turn) {
				worker.run_one({0, 100}); worker.take_actions();
				if (mode == 12) {
					if (auto activation = worker.snapshot_activation()) {
						check(worker.snapshot_activated(*incoming, activation->token) == ValidationAck::Accepted,
							"funded historical incoming image activates after publication");
					}
				}
				result = worker.take_snapshot_result();
			}
			if (mode == 12) {
				check(result && result->reason == SnapshotReason::Installed && !worker.fenced() && worker.base_index() == 1 && worker.retained_log_bytes() == 12288,
					"incoming capture grows funding before preserving an oversized historical suffix");
				check(worker.storage_frontier().generation == before.generation + 1,
					"funded incoming capture publishes its replacement generation");
			} else {
			check(result && result->reason == SnapshotReason::Rejected && result->rejection == (mode == 5 ? InstallRejectReason::StaleTerm : InstallRejectReason::CaughtUp) &&
				result->receiver_term == (mode == 6 ? 1u : 2u) && !worker.fenced() && worker.base_index() == 0,
				"incoming rejection bypasses unavailable historical suffix funding");
			check(worker.storage_frontier().generation == before.generation && worker.storage_frontier().sequence == before.sequence + (mode == 7 ? 1 : 0),
				"higher-term rejection persists hard state without replacement publication");
			}
			worker.close();
			for (unsigned turn = 0; turn < 1000 && !worker.drained(); ++turn) { worker.run_one({0, 100}); }
			check(worker.drained(), "pressure-rejected incoming candidate drains");
			continue;
		}
		auto capture = worker.reserve_checkpoint(5);
		check(bool(capture), "operating-capacity reservation fits without reserving retained maxima"); if (!capture) { continue; }
		worker.attach_capture(*capture, {70, 1, mode == 4 ? 2u : 1u, mode == 3 ? 1u : 0u});
		if (growing) {
			worker.offer_application_chunk(*capture, "i");
			for (Index through = 13; through <= 25; through += 4) {
				AppendRequest request{1, through, through - 4, 1, through, 0, {}};
				for (Index index = through - 3; index <= through; ++index) { request.entries.push_back({index, 1, EntryKind::Command, std::string(64, 'g')}); }
				bool accepted = false;
				for (unsigned turn = 0; turn < 1000 && worker.applied_index() < through; ++turn) {
					if (!accepted) { accepted = worker.try_submit(Receive{2, request}) == SubmitResult::Accepted; }
					worker.run_one({0, 100});
					for (const auto& action : worker.take_actions()) { if (auto batch = std::get_if<Committed>(&action)) { worker.applied({batch->entries.back().index}); } }
				}
				check(accepted && worker.applied_index() == through, "retained history grows during application preparation");
			}
			bool sealed = false;
			for (unsigned turn = 0; turn < 1000 && !sealed; ++turn) {
				sealed = worker.offer_application_chunk(*capture, "mage", true) == SubmitResult::Accepted;
				if (!sealed) {
					worker.run_one({0, 100});
					for (const auto& action : worker.take_actions()) { if (auto batch = std::get_if<Committed>(&action)) { worker.applied({batch->entries.back().index}); } }
				}
			}
			check(sealed, "growing capture seals after concurrent protocol progress");
		} else { worker.offer_application_chunk(*capture, "image", true); }
		bool published = false, refused = false, invalid = false;
		for (unsigned turn = 0; turn < 1000 && !published && !refused && !invalid && !worker.fenced(); ++turn) {
			refused = worker.run_one({0, 100}) == TurnResult::Pressure;
			for (const auto& action : worker.take_actions()) {
				published |= std::holds_alternative<CheckpointPublished>(action);
				if (auto rejection = std::get_if<Reject>(&action)) { invalid |= rejection->request == 70 && rejection->reason == RejectReason::InvalidCheckpoint; }
			}
		}
		if (rejected) {
			check(invalid && !refused && !published && !worker.fenced() && worker.base_index() == 0,
				"invalid and stale-epoch captures reject without historical suffix funding");
		} else if (pressure) {
			check(refused && !worker.fenced() && worker.base_index() == 0 && worker.checkpoint_active(*capture),
				"funding refusal preserves the candidate and unfrozen Core");
			check(worker.cancel_checkpoint(*capture) == CancelResult::Canceled, "unfunded capture remains cancelable");
		} else {
			check(published && !worker.fenced() && worker.base_index() == 1 && worker.retained_log_bytes() == (growing ? 9216 : 8192),
				"funded capture publishes a suffix larger than operating capacity");
		}
		worker.close();
		for (unsigned turn = 0; turn < 1000 && !worker.drained(); ++turn) { worker.run_one({0, 100}); }
		check(worker.drained(), "lowered-limit historical retirement makes bounded shutdown progress");
		}
		if (!pressure) {
			Worker reopened(io, fixed, quota, narrow, compact, scheduling);
			std::string image;
			reopened.recover([&](auto& reader) {
				image.resize(static_cast<std::size_t>(reader.descriptor().length));
				reader.read_at(0, std::span<char>(image.data(), image.size()));
			});
			for (unsigned turn = 0; turn < 1000 && !reopened.ready() && !reopened.fenced(); ++turn) { reopened.run_one({0, 100}); }
			check(reopened.ready() && image == "image" && reopened.base_index() == 1 && reopened.retained_log_bytes() == (growing ? 9216 : 8192),
				"grown checkpoint reopens with its complete historical suffix and application image");
			reopened.close();
			for (unsigned turn = 0; turn < 1000 && !reopened.drained(); ++turn) { reopened.run_one({0, 100}); }
			check(reopened.drained(), "reopened grown checkpoint drains historical retirement");
		}
	}
}
// Track C, D10 through the Worker: a repair rewinds and redelivers; a capture taken before
// it is rejected even when attached after it (R21); a repair waits for a checkpoint in flight.
void worker_repair() {
	auto directory = std::filesystem::current_path() / ".scratch" / ("worker-repair-" + std::to_string(::getpid()));
	std::filesystem::create_directories(directory); ::chmod(directory.c_str(), 0700);
	struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{directory};
	FaultIO io(directory); Worker worker(io, configuration(), {{256 * 1024, 512}, {16 * 1024, 3}, {64 * 1024, 4}, 8, 3}, limits(), compact);
	start_single(worker, 'R');
	std::vector<std::string> applied;
	std::vector<RepairCompleted> repaired;
	std::vector<Reject> rejected;
	unsigned published = 0;
	auto pump = [&] {
		worker.run_one({100, 100});
		for (const auto& action : worker.take_actions()) {
			if (auto batch = std::get_if<Committed>(&action)) {
				for (const auto& e : batch->entries) { if (e.kind == EntryKind::Command) { applied.push_back(e.payload); } }
				worker.applied({batch->entries.back().index});
			} else if (auto r = std::get_if<RepairCompleted>(&action)) { repaired.push_back(*r);
			} else if (auto r = std::get_if<Reject>(&action)) { rejected.push_back(*r);
			} else { published += std::holds_alternative<CheckpointPublished>(action); }
		}
	};
	auto submit = [&](Event event) {
		SubmitResult result = SubmitResult::Busy;
		for (unsigned turn = 0; turn < 100 && result == SubmitResult::Busy; ++turn) { result = worker.try_submit(event); if (result == SubmitResult::Busy) { pump(); } }
		return result;
	};
	for (RequestId r = 1; r <= 3; ++r) { check(submit(Propose{r, "w" + std::to_string(r)}) == SubmitResult::Accepted, "repair fixture proposes"); }
	for (unsigned turn = 0; turn < 100 && worker.applied_index() < 4; ++turn) { pump(); }
	const auto reference = applied;
	check(reference == std::vector<std::string>{"w1", "w2", "w3"} && worker.applied_index() == 4 && worker.epoch() == 0, "repair fixture applies three commands");
	const std::uint64_t before = worker.epoch();  // a capture of the state before the repair
	applied = {"w1"};  // the host restored its image at index 2: the no-op and w1
	check(submit(Repair{40, {2, worker.term()}}) == SubmitResult::Accepted, "a single voter accepts a repair");
	for (unsigned turn = 0; turn < 100 && (repaired.empty() || worker.applied_index() < 4); ++turn) { pump(); }
	check(repaired.size() == 1 && repaired[0].boundary.index == 2 && worker.epoch() == 1 && applied == reference, "the Worker redelivers after a repair and advances the epoch");
	auto id = worker.reserve_checkpoint(16);
	check(bool(id) && submit(Repair{41, {2, worker.term()}}) == SubmitResult::Busy, "a repair waits for a checkpoint in flight");
	if (id) {
		worker.attach_capture(*id, {42, 3, worker.term(), before}); worker.offer_application_chunk(*id, "stale", true);
		for (unsigned turn = 0; turn < 100 && worker.checkpoint_active(*id); ++turn) { pump(); }
		bool stale = false;
		for (const auto& r : rejected) { stale |= r.request == 42 && r.reason == RejectReason::InvalidCheckpoint; }
		check(stale && published == 0, "a capture from before the repair is rejected though attached after it (R21)");
	}
	id = worker.reserve_checkpoint(16);
	if (id) {
		worker.attach_capture(*id, {43, 3, worker.term(), worker.epoch()}); worker.offer_application_chunk(*id, "fresh", true);
		for (unsigned turn = 0; turn < 100 && !published; ++turn) { pump(); }
		check(published == 1 && worker.base_index() == 3 && !worker.fenced(), "a capture under the current epoch publishes");
	}
}
void checkpoint_faults() {
	for (bool publication : {false, true}) {
		auto directory = std::filesystem::current_path() / ".scratch" / ("worker-cp-fault-" + std::to_string(::getpid()) + "-" + std::to_string(publication));
		std::filesystem::create_directories(directory); ::chmod(directory.c_str(), 0700);
		struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{directory};
		auto quota = kronuz::journal::AdmissionLimits{{256 * 1024, 512}, {16 * 1024, 3}, {64 * 1024, 4}, 8, 3};
		{
			FaultIO io(directory); Worker worker(io, configuration(), quota, limits(), compact); start_single(worker, 'F');
			auto id = worker.reserve_checkpoint(16); worker.attach_capture(*id, {1, 1, 1}); worker.offer_application_chunk(*id, "image", true);
			auto synced = io.directory_syncs;
			if (!publication) { worker.try_submit(Read{20}); io.fail_sync = true; }
			for (unsigned turn = 0; turn < 100 && !worker.fenced(); ++turn) {
				worker.run_one({100, 100});
				if (publication && io.directory_syncs >= synced + 2) { io.fail_sync = true; }
			}
			check(worker.fenced() && worker.role() == Role::Fenced && worker.accounting()->tainted, "uncertain preparation or publication fences both owned modules");
			if (!publication) { auto held = worker.take_actions(); check(held.size() == 1 && std::holds_alternative<ReadReady>(held[0]), "preparation failure retains occupied foreground output"); }
			auto terminal = worker.take_actions(); check(terminal.size() == 1 && std::holds_alternative<Fenced>(terminal[0]), "checkpoint failure retains a terminal notice");
		}
		{
			FaultIO io(directory); Worker worker(io, configuration(), quota, limits(), compact); std::string image;
			worker.recover([&](auto& reader) { image.resize(static_cast<std::size_t>(reader.descriptor().length)); reader.read_at(0, std::span<char>(image.data(), image.size())); });
			for (unsigned turn = 0; turn < 100 && !worker.ready(); ++turn) { worker.run_one({100, 100}); }
			check(worker.ready() && worker.committed() == 1 && (worker.base_index() == 0 || (worker.base_index() == 1 && image == "image")), "fresh recovery retains acknowledged state after uncertain checkpoint IO");
		}
	}
}

void checkpoint_format_recovery() {
	for (bool known : {false, true}) {
		SnapshotFixture::Directory directory("format-recovery-" + std::to_string(known));
		{
			FaultIO io(directory.path); Worker worker(io, configuration(), SnapshotFixture::quota(), limits(), compact, {4, 1}, known ? std::optional<SnapshotLimits>{{7, 100000}} : std::nullopt);
			kronuz::journal::Identity identity{}; identity[0] = 'f'; worker.create(identity);
			for (unsigned turn = 0; turn < 100 && !worker.ready(); ++turn) { worker.run_one({0, 100}); } worker.try_submit(Start{}); worker.take_actions();
			auto pump = [&] { worker.run_one({100, 100}); for (const auto& action : worker.take_actions()) { if (auto committed = std::get_if<Committed>(&action)) { worker.applied({committed->entries.back().index}); } } };
			bool asked = false;
			for (unsigned turn = 0; turn < 100 && worker.applied_index() != 1; ++turn) { request_noop(worker, asked); pump(); }
			auto id = worker.reserve_checkpoint(5); if (!id) { check(false, "format fixture reserves local capture"); continue; }
			worker.attach_capture(*id, {1, 1, worker.term()}); worker.offer_application_chunk(*id, "image", true);
			for (unsigned turn = 0; turn < 100 && worker.base_index() != 1; ++turn) { pump(); }
			check(worker.base_index() == 1 && !worker.fenced(), "format fixture publishes exact local image");
		}
		{
			FaultIO io(directory.path); Worker worker(io, configuration(), SnapshotFixture::quota(), limits(), compact, {4, 1}, SnapshotLimits{8, 100000}); bool restored = false;
			auto restore = [&](auto& reader) { std::array<char, 5> bytes{}; reader.read_at(0, bytes); restored = std::string_view(bytes.data(), bytes.size()) == "image"; };
			if (known) { check(throws([&] { worker.recover(restore); }) && worker.fenced() && !restored, "changed format policy rejects known persisted format before application activation"); }
			else { worker.recover(restore); for (unsigned turn = 0; turn < 100 && !worker.ready(); ++turn) { worker.run_one({100, 100}); } check(restored && worker.ready() && worker.base_index() == 1 && !worker.snapshot_source(), "legacy unknown-format image remains recoverable without inferred export format"); }
		}
	}
}
