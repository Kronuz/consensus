// Worker's incoming snapshots: reception and validation, policy, cancellation, installation, reopening, admission and rejoin
#include "worker_test_support.h"

using namespace worker_test_detail;

void snapshot_reception_and_validation() {
	for (std::size_t length : {std::size_t{0}, std::size_t{9}, std::size_t{65553}}) {
		SnapshotFixture fixture("validation-" + std::to_string(length)); auto& worker = fixture.worker; fixture.io.artifact_read_chunk = 3;
		std::string payload(length, 'x'); auto before = worker.storage_frontier(); auto id = worker.reserve_snapshot(fixture.context(payload));
		check(id.has_value() && !worker.reserve_checkpoint(16) && !worker.reserve_snapshot(fixture.context(payload)), "local and incoming capture share one reserved replacement slot");
		if (!id) { continue; } fixture.send(*id, payload);
		check(throws([&] { worker.offer_snapshot_chunk(*id, payload.size(), "", true); }), "input closes immediately after the accepted final marker");
		std::string candidate; Token previous = 0, eof = 0; bool held = false;
		for (unsigned turn = 0; turn < 150000 && !eof; ++turn) {
			fixture.pump(); auto view = worker.validation_chunk(); if (!view) { continue; }
			check(view->chunk > previous && view->offset == candidate.size(), "validation views have exact offsets and fresh monotonic tokens");
			check(worker.validation_succeeded(*id, view->chunk) == ValidationAck::NotReady, "data or unconsumed EOF cannot declare semantic success");
			if (!view->verified_eof) {
				check(!view->bytes.empty() && view->bytes.size() <= 65536, "candidate data is bounded and distinct from verified EOF");
				if (!held) {
					auto token = view->chunk; auto data = std::string(view->bytes.data(), view->bytes.size()); auto reads = fixture.io.payload_reads; auto scans = fixture.io.scans; unsigned admitted = 0;
					for (unsigned wait = 0; wait < 12; ++wait) { admitted += worker.try_submit(Read{100 + wait}) == SubmitResult::Accepted; fixture.pump(); }
					check(admitted >= 3 && fixture.io.scans > scans, "held data view permits ordinary admission and bounded reclamation");
					auto same = worker.validation_chunk();
					check(same && same->chunk == token && std::string(same->bytes.data(), same->bytes.size()) == data && fixture.io.payload_reads == reads, "held validation view stays stable and does not occupy ordinary consensus output"); held = true;
				}
				candidate.append(view->bytes.data(), view->bytes.size());
			} else { check(view->bytes.empty() && candidate == payload, "verified EOF follows complete matching candidate data"); eof = view->chunk; }
			previous = view->chunk;
			check(worker.consume_validation(*id, view->chunk + 1000000) == ValidationAck::Stale && worker.consume_validation(*id, view->chunk) == ValidationAck::Accepted && worker.consume_validation(*id, view->chunk) == ValidationAck::Stale, "only an exact unconsumed validation token advances the mailbox");
		}
		check(eof && worker.validation_succeeded(*id, eof + 1) == ValidationAck::Stale && worker.validation_succeeded(*id, eof) == ValidationAck::Accepted && worker.validation_succeeded(*id, eof) == ValidationAck::Stale, "semantic success requires exactly the consumed verified EOF");
		unsigned validated_admission = 0; auto validated_scans = fixture.io.scans;
		for (unsigned turn = 0; turn < 20; ++turn) { validated_admission += worker.try_submit(Read{200 + turn}) == SubmitResult::Accepted; fixture.pump(); }
		check(validated_admission >= 3 && fixture.io.scans > validated_scans, "validated unpublished candidate permits ordinary traffic and reclamation");
		auto after = worker.storage_frontier();
		check(worker.snapshot_validated(*id) && !worker.take_snapshot_result() && !worker.fenced() && !worker.busy() && worker.term() == 0 && worker.base_index() == 0 && after.generation == before.generation && after.sequence == before.sequence && !after.checkpoint && !fixture.unexpected_install, "validated candidate changes no incoming Core state, generation, activation or ordinary admission");
		check(worker.cancel_snapshot(*id) == CancelResult::Canceled && !worker.reserve_checkpoint(16) && !worker.reserve_snapshot(fixture.context(payload)), "cancelable validated candidate retains terminal-result backpressure on both replacement APIs");
		unsigned accepted = 0;
		for (unsigned turn = 0; turn < 20; ++turn) { accepted += worker.try_submit(Read{300 + turn}) == SubmitResult::Accepted; fixture.pump(); }
		check(accepted >= 3 && !worker.reserve_checkpoint(16) && !worker.reserve_snapshot(fixture.context(payload)), "held snapshot result blocks only replacement work while ordinary consensus continues");
		auto result = worker.take_snapshot_result(); check(result && result->reason == SnapshotReason::Canceled && result->context.transfer == 17 && !worker.take_snapshot_result(), "snapshot cancellation result is correlated and delivered exactly once");
		check(worker.consume_validation(*id, eof) == ValidationAck::Stale && worker.validation_succeeded(*id, eof) == ValidationAck::Stale && worker.cancel_snapshot(*id) == CancelResult::Stale, "completed snapshot tokens cannot mutate another operation");
		auto next = worker.reserve_snapshot(fixture.context("next")); check(next.has_value(), "drained result permits a new replacement reservation");
		check(worker.consume_validation(*id, eof) == ValidationAck::Stale && worker.validation_succeeded(*id, eof) == ValidationAck::Stale && !worker.snapshot_validated(*next), "old-operation callbacks leave the new incoming candidate untouched");
		worker.cancel_snapshot(*next); worker.take_snapshot_result();
	}
}
void snapshot_policy_and_rejection() {
	SnapshotFixture fixture("policy"); auto& worker = fixture.worker; auto context = fixture.context("abc"); auto used = worker.accounting()->used;
	auto local = worker.reserve_checkpoint(16); check(local && !worker.reserve_snapshot(context), "reserved local checkpoint excludes inbound replacement"); if (local) { worker.cancel_checkpoint(*local); }
	for (unsigned fault = 0; fault < 9; ++fault) {
		auto invalid = context;
		switch (fault) { case 0: invalid.request = 0; break; case 1: invalid.transfer = 0; break; case 2: invalid.authenticated_peer = 1; break; case 3: invalid.authenticated_peer = 0; break; case 4: invalid.leader_term = 0; break; case 5: invalid.descriptor.configuration[0] ^= 1; break; case 6: invalid.descriptor.application_format = 8; break; case 7: invalid.descriptor.application_bytes = 100001; break; case 8: invalid.descriptor.term = 2; break; }
		check(throws([&] { worker.reserve_snapshot(invalid); }) && !worker.fenced() && worker.accounting()->used == used && !worker.take_snapshot_result(), "malformed snapshot policy/context reserves nothing and queues no result");
	}
	auto id = worker.reserve_snapshot(context); if (!id) { check(false, "policy fixture reservation"); return; }
	check(worker.snapshot_context(*id) && worker.snapshot_context(*id)->descriptor == context.descriptor, "matching incoming capability exposes its immutable validation boundary");
	check(throws([&] { worker.offer_snapshot_chunk(*id, 1, "a"); }) && throws([&] { worker.offer_snapshot_chunk(*id, 0, ""); }) && throws([&] { worker.offer_snapshot_chunk(*id, 0, "a", true); }) && throws([&] { worker.offer_snapshot_chunk(*id, 0, "abcd", true); }) && throws([&] { worker.offer_snapshot_chunk(*id, 0, std::string(65537, 'x')); }) && !worker.fenced(), "invalid offsets, zero chunks, early final and excess sizes leave reception unchanged");
	auto first = worker.offer_snapshot_chunk(*id, 0, "a"); auto busy = worker.offer_snapshot_chunk(*id, 1, "b");
	check(first.result == SubmitResult::Accepted && first.next_offset == 1 && busy.result == SubmitResult::Busy && busy.next_offset == 1 && throws([&] { worker.offer_snapshot_chunk(*id, 0, "a"); }), "busy input accepts no bytes and duplicate offsets reject");
	for (unsigned turn = 0; turn < 100 && worker.offer_snapshot_chunk(*id, 1, "bc").result == SubmitResult::Busy; ++turn) { fixture.pump(); }
	SnapshotOffer final{SubmitResult::Busy, 3};
	for (unsigned turn = 0; turn < 100 && final.result == SubmitResult::Busy; ++turn) { fixture.pump(); final = worker.offer_snapshot_chunk(*id, 3, "", true); }
	check(final.result == SubmitResult::Accepted, "empty final marker closes a fully offered nonempty image");
	SnapshotFixture other("foreign"); auto other_id = other.worker.reserve_snapshot(other.context("abc"));
	check(other_id && worker.consume_validation(*other_id, 1) == ValidationAck::Stale && worker.validation_succeeded(*other_id, 1) == ValidationAck::Stale && worker.cancel_snapshot(*other_id) == CancelResult::Stale && throws([&] { worker.offer_snapshot_chunk(*other_id, 0, "a"); }), "foreign session callbacks cannot change an incoming candidate");
	check(other_id && !worker.snapshot_context(*other_id), "foreign snapshot context capability exposes no metadata");
	check(worker.reject_snapshot_validation(*id) == CancelResult::Canceled, "semantic rejection cancels healthy staged storage");
	check(!worker.snapshot_context(*id), "canceled snapshot context capability exposes no metadata");
	auto rejected = worker.take_snapshot_result(); check(rejected && rejected->reason == SnapshotReason::InvalidApplication && !worker.fenced(), "semantic rejection is a correlated healthy result");
	context.descriptor.application_crc32c ^= 1; id = worker.reserve_snapshot(context); fixture.send(*id, "abc");
	for (unsigned turn = 0; turn < 100 && worker.accounting()->tickets; ++turn) { fixture.pump(); }
	rejected = worker.take_snapshot_result(); check(rejected && rejected->reason == SnapshotReason::InvalidImage && !worker.fenced() && !worker.validation_chunk() && fixture.io.payload_reads == 0, "remote checksum mismatch rejects before readback without fencing storage");
	SnapshotFixture disabled("disabled", std::nullopt); check(throws([&] { disabled.worker.reserve_snapshot(context); }) && !disabled.worker.fenced(), "existing callers keep reception disabled until configured");
	auto capacity = SnapshotFixture::quota(); capacity.replacement_pool = {}; SnapshotFixture pressure("pressure", SnapshotLimits{7, 100000}, capacity);
	check(!pressure.worker.reserve_snapshot(pressure.context("abc")) && !pressure.worker.take_snapshot_result() && !pressure.worker.fenced(), "replacement pressure creates no incoming operation or terminal result");
}
}
void snapshot_cancellation_phases() {
	for (unsigned phase = 0; phase < 8; ++phase) {
		SnapshotFixture fixture("cancel-" + std::to_string(phase)); auto& worker = fixture.worker;
		auto baseline = worker.accounting()->used; std::string payload(17, 'c'); auto id = worker.reserve_snapshot(fixture.context(payload));
		if (!id) { check(false, "cancellation fixture reserves replacement"); continue; }
		Token eof = 0; auto barriers = fixture.io.directory_syncs;
		if (phase == 1) { for (unsigned turn = 0; turn < 20 && !fixture.io.artifacts; ++turn) { fixture.pump(); } }
		if (phase == 2) {
			worker.offer_snapshot_chunk(*id, 0, "part");
			for (unsigned turn = 0; turn < 10; ++turn) { fixture.pump(); }
		}
		if (phase >= 3) {
			fixture.send(*id, payload);
			for (unsigned turn = 0; turn < 200; ++turn) {
				fixture.pump(); auto view = worker.validation_chunk();
				if (phase == 3 && fixture.io.directory_syncs >= barriers + 1 && !fixture.io.artifact_opens) { break; }
				if (!view) { continue; }
				if (phase == 4 && !view->verified_eof) { break; }
				if (view->verified_eof) {
					eof = view->chunk;
					if (phase >= 6) { worker.consume_validation(*id, eof); }
					if (phase == 7) { worker.validation_succeeded(*id, eof); }
					break;
				}
				worker.consume_validation(*id, view->chunk);
			}
		}
		check(phase == 0 || (phase == 1 ? fixture.io.artifacts > 0 : phase == 2 ? fixture.staged_bytes() == kronuz::journal::detail::artifact_header_size + 4 : phase == 3 ? fixture.io.directory_syncs >= barriers + 1 && !fixture.io.artifact_opens : phase == 4 ? worker.validation_chunk() && !worker.validation_chunk()->verified_eof : phase == 5 ? worker.validation_chunk() && worker.validation_chunk()->verified_eof : phase == 6 ? eof && !worker.validation_chunk() : worker.snapshot_validated(*id)), "cancellation reaches its explicit targeted phase witness");
		check(worker.cancel_snapshot(*id) == CancelResult::Canceled && !worker.validation_chunk() && !worker.fenced(), "every unpublished receive/validation phase cancels without a storage fence");
		check(worker.consume_validation(*id, eof) == ValidationAck::Stale && worker.validation_succeeded(*id, eof) == ValidationAck::Stale, "cancellation invalidates outstanding data and semantic callbacks");
		check(!worker.reserve_checkpoint(8), "held cancellation result retains replacement exclusion");
		worker.take_snapshot_result();
		for (unsigned turn = 0; turn < 300 && worker.accounting()->used != baseline; ++turn) { fixture.pump(); }
		check(worker.accounting()->used == baseline, "cancel closes validation pins and reclaims exact staged byte/name charges");
		auto local = worker.reserve_checkpoint(8); check(bool(local), "incoming cancellation releases the shared local checkpoint slot");
		if (local) { check(worker.cancel_checkpoint(*local) == CancelResult::Canceled, "local checkpoint cancellation remains valid after every incoming phase"); }
	}
}
void snapshot_read_faults() {
	for (unsigned fault = 0; fault < 5; ++fault) {
		SnapshotFixture fixture("read-fault-" + std::to_string(fault)); auto& worker = fixture.worker;
		auto id = worker.reserve_snapshot(fixture.context("payload")); if (!id) { check(false, "fault fixture reserves replacement"); continue; }
		auto barriers = fixture.io.directory_syncs;
		fixture.send(*id, "payload");
		for (unsigned turn = 0; turn < 100 && !fixture.io.artifact_opens; ++turn) {
			if (fault < 2 && fixture.io.directory_syncs >= barriers + 1) { break; }
			fixture.pump();
		}
		// Admission is idle here; retain its output before arming the fault.
		check(worker.try_submit(Read{71}) == SubmitResult::Accepted, "read fault starts with accepted ordinary output retained");
		if (fault == 4) { fixture.io.corrupt_payload_read = true; }
		else { fixture.io.fail_read = true; fixture.io.read_failure_after = fault % 2; }
		for (unsigned turn = 0; turn < 100 && !worker.fenced(); ++turn) {
			worker.run_one({0, 100});
			if (auto view = worker.validation_chunk()) {
				check(!view->verified_eof, "corrupt readback never exposes verified EOF"); worker.consume_validation(*id, view->chunk);
			}
		}
		check(worker.fenced() && !worker.validation_chunk() && !worker.take_snapshot_result() && worker.consume_validation(*id, 1) == ValidationAck::Fenced, "metadata/payload failures and final checksum corruption fence all receiver capabilities");
		bool notice = false; for (const auto& action : worker.take_actions()) { notice |= std::holds_alternative<Fenced>(action); }
		worker.run_one({0, 100}); for (const auto& action : worker.take_actions()) { notice |= std::holds_alternative<Fenced>(action); }
		check(notice && !fixture.unexpected_install, "storage fault retains a global fence notice without incoming publication");
	}
}

void snapshot_restart_cleanup() {
	for (bool sealed : {false, true}) {
		SnapshotFixture::Directory directory("restart-" + std::to_string(sealed));
		kronuz::journal::StorageResources baseline{};
		{
			FaultIO io(directory.path); Worker worker(io, SnapshotFixture::fixed(), SnapshotFixture::quota(), limits(), compact, {4, 1}, SnapshotLimits{7, 100000});
			kronuz::journal::Identity identity{}; identity[0] = 'S'; worker.create(identity);
			while (!worker.ready()) { worker.run_one({0, 100}); }
			baseline = worker.accounting()->used;
			auto fixed = SnapshotFixture::fixed(); std::string payload(17, 'r');
			SnapshotContext context{2, 1, 13, 17, {fixed.cluster, fixed.configuration, 7, 1, 1, payload.size(), kronuz::journal::crc32c(payload)}};
			auto id = worker.reserve_snapshot(context); if (!id) { check(false, "restart fixture reserves replacement"); continue; }
			worker.offer_snapshot_chunk(*id, 0, sealed ? payload : std::string("partial"), sealed);
			for (unsigned turn = 0; turn < 50; ++turn) { worker.run_one({0, 100}); worker.take_actions(); }
			std::uint64_t staged = 0; for (const auto& entry : std::filesystem::directory_iterator(directory.path)) { if (entry.path().filename().string().starts_with("artifact-")) { staged += entry.file_size(); } }
			check(staged == kronuz::journal::detail::artifact_header_size + (sealed ? payload.size() : 7) && (!sealed || worker.validation_chunk()), "restart fixture leaves actual unpublished artifact bytes and optionally a held verifier view");
		}
		{
			FaultIO io(directory.path); Worker worker(io, SnapshotFixture::fixed(), SnapshotFixture::quota(), limits(), compact, {4, 1}, SnapshotLimits{7, 100000});
			bool restored = false; worker.recover([&](auto&) { restored = true; });
			for (unsigned turn = 0; turn < 300; ++turn) { worker.run_one({0, 100}); worker.take_actions(); }
			check(worker.ready() && !worker.fenced() && !restored && worker.base_index() == 0 && worker.committed() == 0 && worker.storage_frontier().sequence == 1 && !worker.storage_frontier().checkpoint, "reopen preserves the old durable frontier without activating an abandoned candidate");
			check(worker.accounting()->used == baseline && !worker.validation_chunk() && !worker.take_snapshot_result(), "restart inventory and bounded reclamation remove abandoned receive artifacts with exact accounting");
		}
	}
}

void snapshot_protocol_progress() {
	SnapshotFixture fixture("protocol-progress"); auto& worker = fixture.worker; fixture.io.artifact_read_chunk = 1024;
	std::map<NodeId, Receive> responses; unsigned sends = 0;
	auto drain = [&] {
		for (const auto& action : worker.take_actions()) {
			if (auto range = std::get_if<Committed>(&action)) { worker.applied({range->entries.back().index}); }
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
	for (unsigned turn = 0; turn < 200 && worker.applied_index() < 1; ++turn) { respond(); worker.run_one({100, 100}); drain(); }
	check(worker.role() == Role::Leader && worker.applied_index() == 1, "incoming progress fixture elects a durable three-voter leader");
	std::string payload(90000, 'p'); auto context = fixture.context(payload); context.leader_term = worker.term();
	auto id = worker.reserve_snapshot(context); if (!id) { check(false, "protocol progress reserves incoming image"); return; }
	auto scan = fixture.io.scans; sends = 0; std::uint64_t offset = 0; Token eof = 0;
	for (unsigned turn = 0; turn < 2000 && !eof; ++turn) {
		if (offset < payload.size()) {
			auto count = std::min<std::size_t>(1024, payload.size() - offset);
			auto result = worker.offer_snapshot_chunk(*id, offset, std::string_view(payload).substr(offset, count), offset + count == payload.size());
			if (result.result == SubmitResult::Accepted) { offset = result.next_offset; }
		}
		respond(); worker.run_one({200 + 20 * turn, 100}); drain();
		if (auto view = worker.validation_chunk(); view && turn % 2 == 0) {
			if (view->verified_eof) { eof = view->chunk; }
			worker.consume_validation(*id, view->chunk);
		}
	}
	check(offset == payload.size() && eof && sends >= 4 && fixture.io.scans >= scan + 4 && !worker.fenced(), "continuous receive and incremental validation preserve protocol timers and reclamation progress");
	check(eof && worker.validation_succeeded(*id, eof) == ValidationAck::Accepted && worker.role() == Role::Leader && worker.base_index() == 0, "semantic validation neither changes leader role nor installs the boundary");
	worker.cancel_snapshot(*id); worker.take_snapshot_result();
}

void snapshot_installation() {
	for (unsigned callback_case = 0; callback_case < 3; ++callback_case) {
		bool failure = callback_case != 0;
		SnapshotFixture fixture("install-" + std::to_string(callback_case)); auto& worker = fixture.worker;
		auto id = worker.reserve_snapshot(fixture.context("image")); if (!id) { check(false, "installation reserves incoming image"); continue; }
		validate_incoming(fixture, *id, "image"); auto before = worker.storage_frontier();
		check(worker.snapshot_activated(*id, 1) == ValidationAck::NotReady && worker.request_install(*id) == SubmitResult::Accepted && worker.request_install(*id) == SubmitResult::Accepted, "installation admission is explicit and matching retries own no extra permit");
		std::optional<SnapshotActivation> activation;
		for (unsigned turn = 0; turn < 200 && !activation && !worker.fenced(); ++turn) { worker.run_one({0, 100}); activation = worker.snapshot_activation(); }
		check(activation && worker.busy() && worker.base_index() == 1 && worker.committed() == 1 && worker.applied_index() == 0 && worker.storage_frontier().generation > before.generation && worker.storage_frontier().sequence == before.sequence && !worker.take_snapshot_result(), "publication retains busy state and exact receiver sequence until application activation");
		if (!activation) { continue; }
		check(worker.cancel_snapshot(*id) == CancelResult::TooLate && worker.snapshot_activated(*id, activation->token + 1) == ValidationAck::Stale, "published installation rejects cancellation and wrong activation tokens");
		if (!failure) {
			SnapshotFixture foreign("install-foreign"); auto foreign_id = foreign.worker.reserve_snapshot(foreign.context("image"));
			check(foreign_id && worker.snapshot_activated(*foreign_id, activation->token) == ValidationAck::Stale && worker.snapshot_activation_failed(*foreign_id, activation->token) == ValidationAck::Stale && worker.snapshot_activation() && !worker.fenced(), "foreign-session activation callbacks cannot consume or fence the current request");
		}
		if (failure) {
			if (callback_case == 2) { fixture.application_state = "image"; check(worker.snapshot_activated(*id, activation->token) == ValidationAck::Accepted, "failure fixture holds a queued activation success under output pressure"); }
			check(worker.snapshot_activation_failed(*id, activation->token) == ValidationAck::Accepted && worker.fenced() && !worker.take_snapshot_result(), "matching activation failure fences immediately under held ordinary output"); continue;
		}
		fixture.application_state = "image"; // Atomic application switch precedes its reliable acknowledgment.
		check(worker.snapshot_activated(*id, activation->token) == ValidationAck::Accepted && worker.snapshot_activated(*id, activation->token) == ValidationAck::Stale && !worker.snapshot_activation(), "activation completion has a reliable independent slot and rejects duplicates");
		auto scans = fixture.io.scans;
		for (unsigned turn = 0; turn < 10; ++turn) { worker.run_one({10000, 100}); }
		check(worker.busy() && !worker.take_snapshot_result() && fixture.io.scans > scans, "held ordinary output retains activation completion while reclamation continues");
		fixture.drain(); worker.run_one({10000, 100}); fixture.drain(); auto result = worker.take_snapshot_result();
		check(result && result->reason == SnapshotReason::Installed && result->receiver_term == 1 && !result->rejection && !worker.busy() && worker.applied_index() == 1 && !worker.fenced() && worker.role() == Role::Follower, "matching activation alone releases cutover and reports durable correlated success with a fresh election deadline");
		unsigned ticks = 0; for (unsigned turn = 0; turn < 20; ++turn) { ticks += worker.try_submit(Tick{10000, 100}) == SubmitResult::Accepted; worker.run_one({10000, 100}); fixture.drain(); }
		check(ticks && worker.term() == 1 && worker.role() == Role::Follower, "delayed activation refreshes the deadline before a same-time admitted Tick");
		Receive append{2, AppendRequest{1, 19, 1, 1, 2, 0, {{2, 1, EntryKind::Command, "next"}}}};
		for (unsigned turn = 0; turn < 100 && worker.try_submit(append) != SubmitResult::Accepted; ++turn) { worker.run_one({10000, 100}); fixture.drain(); }
		for (unsigned turn = 0; turn < 100 && worker.applied_index() < 2; ++turn) { worker.run_one({10000, 100}); fixture.drain(); }
		check(worker.applied_index() == 2 && worker.committed() == 2 && fixture.application_state == "image/next" && !worker.fenced(), "live installation resumes durable replication and application delivery");
		auto local = worker.reserve_checkpoint(8); check(bool(local), "drained installation result permits another local checkpoint"); if (local) { worker.cancel_checkpoint(*local); }
	}
	SnapshotFixture fixture("install-cancel"); auto& worker = fixture.worker;
	auto id = worker.reserve_snapshot(fixture.context("image")); if (!id) { return; } validate_incoming(fixture, *id, "image");
	auto outstanding = worker.accounting()->outstanding;
	check(worker.request_install(*id) == SubmitResult::Accepted && worker.accounting()->outstanding.logical_bytes > outstanding.logical_bytes && worker.cancel_snapshot(*id) == CancelResult::Canceled && !worker.busy(), "pre-Core cancellation refunds the dedicated control permit without mutating consensus");
	worker.take_snapshot_result(); unsigned accepted = 0; for (unsigned turn = 0; turn < 10; ++turn) { accepted += worker.try_submit(Read{300 + turn}) == SubmitResult::Accepted; fixture.pump(); }
	check(accepted >= 3 && worker.accounting()->outstanding.logical_bytes == 0, "canceling accepted install clears debt and all reservation ownership");
}

void snapshot_rejection_branches() {
	for (unsigned branch = 0; branch < 3; ++branch) {
		SnapshotFixture fixture("install-reject-" + std::to_string(branch)); auto& worker = fixture.worker;
		if (branch) {
			Receive prefix{2, AppendRequest{1, 30, 0, 0, 1, 0, {{1, 1, EntryKind::NoOp, ""}}}};
			for (unsigned turn = 0; turn < 100 && worker.try_submit(prefix) != SubmitResult::Accepted; ++turn) { fixture.pump(); }
			for (unsigned turn = 0; turn < 100 && worker.applied_index() != 1; ++turn) { fixture.pump(); }
		}
		auto context = fixture.context("image"); if (branch == 2) { context.leader_term = 2; }
		auto id = worker.reserve_snapshot(context); if (!id) { check(false, "rejection fixture reserves candidate"); continue; } validate_incoming(fixture, *id, "image");
		if (!branch) {
			Receive newer{2, AppendRequest{2, 31, 0, 0, 0, 0, {}}};
			for (unsigned turn = 0; turn < 100 && worker.try_submit(newer) != SubmitResult::Accepted; ++turn) { fixture.pump(); }
			for (unsigned turn = 0; turn < 100 && (worker.busy() || worker.term() != 2); ++turn) { fixture.pump(); } fixture.drain();
		}
		auto before = worker.storage_frontier(); check(worker.request_install(*id) == SubmitResult::Accepted, "validated candidate admits each Core rejection branch");
		bool saw_pending = false; std::optional<SnapshotResult> result;
		for (unsigned turn = 0; turn < 100 && !result; ++turn) {
			worker.run_one({0, 100});
			if (branch == 2 && worker.busy() && worker.term() == 2 && worker.storage_frontier().sequence == before.sequence) {
				saw_pending = true; check(worker.cancel_snapshot(*id) == CancelResult::TooLate && !worker.take_snapshot_result(), "higher-term caught-up rejection waits for owned ordinary persistence");
			}
			fixture.drain(); result = worker.take_snapshot_result();
		}
		check(result && result->reason == SnapshotReason::Rejected && result->rejection == (branch ? InstallRejectReason::CaughtUp : InstallRejectReason::StaleTerm) && result->receiver_term == (branch == 1 ? 1 : 2) && !worker.busy() && !worker.fenced() && !worker.snapshot_activation(), "Core rejection is correlated only after durable receiver state and never activates the image");
		check(worker.storage_frontier().generation == before.generation && !worker.storage_frontier().checkpoint && (branch != 2 || (saw_pending && worker.storage_frontier().sequence == before.sequence + 1)), "rejection publishes no replacement and higher-term caught-up persists one local hard-state batch");
	}
}

void snapshot_old_application() {
	for (unsigned completion = 0; completion < 3; ++completion) {
		SnapshotFixture fixture("install-old-application-" + std::to_string(completion)); auto& worker = fixture.worker;
		Receive prefix{2, AppendRequest{1, 33, 0, 0, 1, 0, {{1, 1, EntryKind::Command, "old"}, {2, 1, EntryKind::Command, "captured"}}}};
		for (unsigned turn = 0; turn < 100 && worker.try_submit(prefix) != SubmitResult::Accepted; ++turn) { fixture.pump(); }
		Index old = 0;
		for (unsigned turn = 0; turn < 100 && !old; ++turn) {
			worker.run_one({0, 100}); for (const auto& action : worker.take_actions()) { if (auto range = std::get_if<Committed>(&action)) { old = range->entries.back().index; } }
		}
		check(old == 1 && worker.applied_index() == 0, "installation holds a real previously delivered application range");
		auto context = fixture.context("image"); context.descriptor.through = 2; auto id = worker.reserve_snapshot(context); if (!id) { continue; }
		validate_incoming(fixture, *id, "image"); check(worker.request_install(*id) == SubmitResult::Accepted, "installation accepts while old application work remains delivered");
		bool applied_while_persisting = false;
		for (unsigned turn = 0; turn < 200 && !worker.storage_frontier().checkpoint; ++turn) {
			fixture.pump(); if (completion == 0 && !applied_while_persisting && worker.busy() && !worker.storage_frontier().checkpoint) { worker.applied({old}); applied_while_persisting = true; }
		}
		check(completion != 0 || applied_while_persisting, "pre-publication application completion occurs while installation owns Core persistence");
		for (unsigned turn = 0; turn < 10; ++turn) { fixture.pump(); }
		if (completion) { check(worker.busy() && !worker.snapshot_activation() && !worker.take_snapshot_result(), "published incoming boundary cannot activate before old application work drains"); }
		if (completion == 2) { worker.application_failed(old, "old application failed"); check(worker.fenced(), "old application failure fences after incoming publication"); continue; }
		if (completion == 1) { worker.applied({old}); }
		auto activation = worker.snapshot_activation(); check(bool(activation), "old application completion releases the dedicated activation request");
		if (activation) { fixture.application_state = "image"; worker.snapshot_activated(*id, activation->token); fixture.pump(); }
		auto result = worker.take_snapshot_result(); check(result && result->reason == SnapshotReason::Installed && worker.applied_index() == 2 && fixture.application_state == "image" && !worker.fenced(), "application completion before or after publication installs the same immutable image");
	}
}

void snapshot_install_reopening() {
	for (bool matching : {false, true}) { for (unsigned close_phase = 0; close_phase < 3; ++close_phase) {
		SnapshotFixture::Directory directory("install-reopen-" + std::to_string(matching) + "-" + std::to_string(close_phase));
		std::uint64_t sequence = 0; std::string live_application = "old"; Term incoming_term = matching && close_phase == 0 ? 1 : 2;
		{
			FaultIO io(directory.path); Worker worker(io, SnapshotFixture::fixed(), SnapshotFixture::quota(), limits(), compact, {4, 1}, SnapshotLimits{7, 100000});
			kronuz::journal::Identity identity{}; identity[0] = 'S'; worker.create(identity); while (!worker.ready()) { worker.run_one({0, 100}); }
			auto drain = [&] { for (const auto& action : worker.take_actions()) { if (auto range = std::get_if<Committed>(&action)) { worker.applied({range->entries.back().index}); } } };
			auto pump = [&] { worker.run_one({0, 100}); drain(); }; worker.try_submit(Start{}); drain();
			Receive vote{2, VoteRequest{1, 0, 0}};
			for (unsigned turn = 0; turn < 100 && worker.try_submit(vote) != SubmitResult::Accepted; ++turn) { pump(); }
			for (unsigned turn = 0; turn < 100 && worker.busy(); ++turn) { pump(); }
			Receive prefix{2, AppendRequest{1, 35, 0, 0, 1, 0, {{1, 1, EntryKind::NoOp, ""}, {2, 1, EntryKind::Command, "captured"}, {3, 1, EntryKind::Command, "retained"}}}};
			for (unsigned turn = 0; turn < 100 && worker.try_submit(prefix) != SubmitResult::Accepted; ++turn) { pump(); }
			for (unsigned turn = 0; turn < 100 && worker.applied_index() != 1; ++turn) { pump(); }
			auto fixed = SnapshotFixture::fixed(); SnapshotContext context{2, incoming_term, 13, 17, {fixed.cluster, fixed.configuration, 7, 2, matching ? Term{1} : Term{2}, 5, kronuz::journal::crc32c("image")}};
			auto id = worker.reserve_snapshot(context); if (!id) { check(false, "reopen fixture reserves incoming image"); continue; }
			worker.offer_snapshot_chunk(*id, 0, "image", true); Token eof = 0; std::string candidate;
			for (unsigned turn = 0; turn < 200 && !eof; ++turn) { pump(); if (auto view = worker.validation_chunk()) { if (view->verified_eof) { eof = view->chunk; } else { candidate.append(view->bytes.data(), view->bytes.size()); } worker.consume_validation(*id, view->chunk); } }
			check(candidate == "image", "reopen fixture builds its unpublished application candidate from verified data");
			worker.validation_succeeded(*id, eof); sequence = worker.storage_frontier().sequence; worker.request_install(*id);
			for (unsigned turn = 0; turn < 200 && !worker.storage_frontier().checkpoint; ++turn) { pump(); }
			check(worker.storage_frontier().checkpoint && worker.storage_frontier().sequence == sequence && worker.base_index() == 0 && !worker.fenced(), "reopen fixture reaches Store publication before Core durable completion");
			if (close_phase) {
				for (unsigned turn = 0; turn < 20 && !worker.snapshot_activation(); ++turn) { pump(); }
				check(worker.snapshot_activation() && worker.base_index() == 2 && worker.applied_index() == 1 && !worker.take_snapshot_result(), "reopen fixture can close after Core publication and before application activation");
				if (close_phase == 2) { live_application = candidate; }
			}
			// Normal close deliberately loses transient activation/correlation state.
		}
		{
			FaultIO io(directory.path); kronuz::journal::Journal journal(io); bool decoded = false;
			auto frontier = journal.recover([](auto, auto) {}, [&](const auto& selected, auto& reader, auto dependencies) {
				std::string bytes(static_cast<std::size_t>(reader.descriptor().length), '\0'); reader.read_at(0, std::span<char>(bytes.data(), bytes.size()));
				auto bundle = decode_checkpoint(bytes, SnapshotFixture::fixed(), selected.base_sequence, selected.dependencies.at(0), limits()); decoded = true;
				check(dependencies.size() == 1 && bundle.storage_sequence == sequence && bundle.application_format == 7 && bundle.state.configuration == SnapshotFixture::fixed() && bundle.state.hard.term == incoming_term && bundle.state.hard.voted_for == (incoming_term == 1 ? std::optional<NodeId>{2} : std::nullopt), "persisted receiver bundle preserves fixed identity and same-term ballot or clears a higher-term ballot");
				check(bundle.state.entries.size() == (matching ? 1 : 0) && (!matching || bundle.state.entries[0].payload == "retained"), "persisted receiver bundle retains only the correctly matching local suffix");
			});
			check(decoded && frontier.identity[0] == 'S' && frontier.sequence == sequence, "receiver storage identity and exact covered sequence survive publication");
		}
		{
			FaultIO io(directory.path); Worker worker(io, SnapshotFixture::fixed(), SnapshotFixture::quota(), limits(), compact, {4, 1}, SnapshotLimits{7, 100000});
			std::string application;
			worker.recover([&](auto& reader) { application.resize(static_cast<std::size_t>(reader.descriptor().length)); reader.read_at(0, std::span<char>(application.data(), application.size())); });
			while (!worker.ready()) { worker.run_one({0, 100}); }
			check(application == "image" && live_application == (close_phase == 2 ? "image" : "old") && worker.term() == incoming_term && worker.base_index() == 2 && worker.committed() == 2 && worker.applied_index() == 2 && worker.storage_frontier().sequence == sequence && !worker.snapshot_activation() && !worker.take_snapshot_result(), "recovery selects the installed image and receiver-local boundary without transient transfer state");
			auto drain = [&] { for (const auto& action : worker.take_actions()) { if (auto range = std::get_if<Committed>(&action)) { for (const auto& entry : range->entries) { if (entry.kind == EntryKind::Command) { application += "/" + entry.payload; } } worker.applied({range->entries.back().index}); } } };
			auto pump = [&] { worker.run_one({0, 100}); drain(); }; worker.try_submit(Start{}); drain();
			for (unsigned turn = 0; turn < 10; ++turn) { pump(); }
			check(application == "image", "recovery does not replay the uncommitted retained suffix");
			Receive next{2, matching ? AppendRequest{2, 36, 3, 1, 3, 0, {}} : AppendRequest{2, 36, 2, 2, 3, 0, {{3, 2, EntryKind::Command, "retained"}}}};
			for (unsigned turn = 0; turn < 100 && worker.try_submit(next) != SubmitResult::Accepted; ++turn) { pump(); }
			for (unsigned turn = 0; turn < 100 && worker.applied_index() != 3; ++turn) { pump(); }
			check(application == "image/retained" && worker.applied_index() == 3 && worker.committed() == 3 && !worker.fenced(), "recovered matching/conflicting suffixes resume replication and reconstruct the same application contents");
		}
	} }
}

// A1: a follower Worker's latest and committed membership across a snapshot install and a
// reopen. Leader 2's change at 2 is only the latest until it commits; its image at 4 carries
// m2, committed at the boundary; m3 appended past it is only the latest, before and after a
// reopen, until leader 2 commits it.
void committed_membership_install() {
	SnapshotFixture::Directory directory("committed-membership");
	const auto fixed = SnapshotFixture::fixed();
	const Membership founding = fixed_membership(fixed);
	auto learners = [&](std::vector<NodeId> extra) { auto m = founding; for (auto id : extra) { m.members.push_back({id, id, MemberRole::Learner}); m.next_incarnation = id + 1; } return m; };
	const Membership m1 = learners({4}), m2 = learners({4, 5}), m3 = learners({4, 5, 6});
	auto configuration = [](Index index, const Membership& m) { return Entry{index, 1, EntryKind::Configuration, encode_membership(m)}; };
	auto expect = [&](const Worker& worker, const Membership& latest, const Membership& committed, Index commit, const std::string& when) {
		check(worker.committed() == commit, when + ": committed through " + std::to_string(commit) + ", got " + std::to_string(worker.committed()));
		check(worker.membership() == latest, when + ": the latest membership");
		check(worker.committed_membership() == committed, when + ": the committed membership");
	};
	auto deliver = [](Worker& worker, auto& pump, Receive message, Index commit) {
		for (unsigned turn = 0; turn < 100 && worker.try_submit(message) != SubmitResult::Accepted; ++turn) { pump(); }
		for (unsigned turn = 0; turn < 100 && (worker.busy() || worker.committed() < commit); ++turn) { pump(); }
	};
	{
		FaultIO io(directory.path); Worker worker(io, fixed, SnapshotFixture::quota(), limits(), compact, {4, 1}, SnapshotLimits{7, 100000});
		kronuz::journal::Identity identity{}; identity[0] = 'M'; worker.create(identity); while (!worker.ready()) { worker.run_one({0, 100}); }
		auto drain = [&] { for (const auto& action : worker.take_actions()) { if (auto range = std::get_if<Committed>(&action)) { worker.applied({range->entries.back().index}); } } };
		auto pump = [&] { worker.run_one({0, 100}); drain(); }; worker.try_submit(Start{}); drain();
		expect(worker, founding, founding, 0, "started");
		deliver(worker, pump, Receive{2, AppendRequest{1, 41, 0, 0, 1, 0, {{1, 1, EntryKind::NoOp, ""}, configuration(2, m1)}}}, 1);
		expect(worker, m1, founding, 1, "m1 appended at 2, commit 1");
		SnapshotContext context{2, 1, 13, 17, {fixed.cluster, fixed.configuration, 7, 4, 1, 5, kronuz::journal::crc32c("image"), m2}};
		auto id = worker.reserve_snapshot(context); if (!id) { check(false, "the follower reserves leader 2's image"); return; }
		worker.offer_snapshot_chunk(*id, 0, "image", true); Token eof = 0;
		for (unsigned turn = 0; turn < 200 && !eof; ++turn) { pump(); if (auto view = worker.validation_chunk()) { if (view->verified_eof) { eof = view->chunk; } worker.consume_validation(*id, view->chunk); } }
		check(eof && worker.validation_succeeded(*id, eof) == ValidationAck::Accepted && worker.request_install(*id) == SubmitResult::Accepted, "the image validates and its install is admitted");
		std::optional<SnapshotActivation> activation;
		for (unsigned turn = 0; turn < 200 && !activation && !worker.fenced(); ++turn) { pump(); activation = worker.snapshot_activation(); }
		check(activation && worker.snapshot_activated(*id, activation->token) == ValidationAck::Accepted, "the install publishes and activates");
		for (unsigned turn = 0; turn < 200 && worker.busy(); ++turn) { pump(); }
		check(worker.base_index() == 4 && !worker.fenced(), "the image is the base at 4");
		expect(worker, m2, m2, 4, "installed at 4");
		deliver(worker, pump, Receive{2, AppendRequest{1, 42, 4, 1, 4, 0, {configuration(5, m3)}}}, 4);
		for (unsigned turn = 0; turn < 20; ++turn) { pump(); }
		expect(worker, m3, m2, 4, "m3 appended at 5 past the image");
	}
	FaultIO io(directory.path); Worker worker(io, fixed, SnapshotFixture::quota(), limits(), compact, {4, 1}, SnapshotLimits{7, 100000});
	worker.recover([](auto&) {});
	for (unsigned turn = 0; turn < 200 && !worker.ready(); ++turn) { worker.run_one({0, 100}); }
	check(worker.ready() && worker.base_index() == 4, "the follower reopens from the image");
	expect(worker, m3, m2, 4, "reopened");
	auto drain = [&] { for (const auto& action : worker.take_actions()) { if (auto range = std::get_if<Committed>(&action)) { worker.applied({range->entries.back().index}); } } };
	auto pump = [&] { worker.run_one({0, 100}); drain(); }; worker.try_submit(Start{}); drain();
	deliver(worker, pump, Receive{2, AppendRequest{1, 43, 5, 1, 5, 0, {}}}, 5);
	expect(worker, m3, m3, 5, "m3 committed after the reopen");
}

void snapshot_install_admission() {
	for (bool all_control_slots : {false, true}) {
		// With all control slots the control pool is the continuation pack, which a campaign holds whole.
		auto capacity = SnapshotFixture::quota(); if (all_control_slots) { capacity.control_pool = Worker::continuation_pack(limits(), {}); }
		SnapshotFixture fixture("install-admission-" + std::to_string(all_control_slots), SnapshotLimits{7, 100000}, capacity); auto& worker = fixture.worker;
		auto context = fixture.context("image"); context.descriptor.through = 2;
		auto id = worker.reserve_snapshot(context); if (!id) { continue; } validate_incoming(fixture, *id, "image");
		if (all_control_slots) {  // the tick sends pre-votes; a grant then starts the campaign's persistence
			for (unsigned turn = 0; turn < 100 && worker.try_submit(Tick{100, 100}) != SubmitResult::Accepted; ++turn) { fixture.pump(); }
			worker.take_actions();
		}
		Event event = all_control_slots ? Event{Receive{2, PreVoteResponse{worker.term(), worker.term() + 1, true}}} : Event{Receive{2, AppendRequest{1, 39, 0, 0, 1, 0, {{1, 1, EntryKind::NoOp, ""}}}}};
		for (unsigned turn = 0; turn < 100 && worker.try_submit(event) != SubmitResult::Accepted; ++turn) { fixture.pump(); }
		check(worker.busy(), "installation admission fixture holds a real ordinary persistence continuation");
		auto reservations = worker.accounting()->outstanding; auto before = worker.storage_frontier(); auto result = worker.request_install(*id);
		if (all_control_slots) {
			check(result == SubmitResult::Pressure && worker.snapshot_validated(*id) && worker.accounting()->outstanding == reservations && worker.storage_frontier().sequence == before.sequence, "control pressure preserves ordinary pack, validated candidate and storage frontier");
			for (unsigned turn = 0; turn < 100 && worker.busy(); ++turn) { worker.run_one({100, 100}); fixture.drain(); }
			check(!worker.busy() && !worker.fenced() && worker.request_install(*id) == SubmitResult::Accepted && worker.cancel_snapshot(*id) == CancelResult::Canceled, "pressure creates no cutover debt and ordinary completion releases control capacity"); worker.take_snapshot_result();
		} else {
			check(result == SubmitResult::Accepted && worker.accounting()->outstanding.logical_bytes > reservations.logical_bytes, "incoming cutover permit coexists with an active ordinary pack");
			for (unsigned turn = 0; turn < 200 && !worker.snapshot_activation(); ++turn) { fixture.pump(); }
			auto activation = worker.snapshot_activation(); check(activation && worker.storage_frontier().sequence > before.sequence && !worker.fenced(), "ordinary pack finishes intact and incoming publication covers its later exact receiver sequence");
			if (activation) { fixture.application_state = "image"; worker.snapshot_activated(*id, activation->token); fixture.pump(); }
			check(worker.take_snapshot_result().has_value() && worker.applied_index() == 2, "admitted installation follows an existing ordinary persistence continuation");
		}
	}
}
void snapshot_publication_faults() {
	// The install's directory syncs: artifacts, generation, the manifest's ordering point, its publication (after the rename).
	for (unsigned fault = 0; fault < 4; ++fault) {
		SnapshotFixture::Directory directory("install-publication-fault-" + std::to_string(fault));
		{
			FaultIO io(directory.path); Worker worker(io, SnapshotFixture::fixed(), SnapshotFixture::quota(), limits(), compact, {4, 1}, SnapshotLimits{7, 100000});
			kronuz::journal::Identity identity{}; identity[0] = 'S'; worker.create(identity); while (!worker.ready()) { worker.run_one({0, 100}); } worker.try_submit(Start{}); worker.take_actions();
			auto fixed = SnapshotFixture::fixed(); SnapshotContext context{2, 1, 13, 17, {fixed.cluster, fixed.configuration, 7, 1, 1, 5, kronuz::journal::crc32c("image")}};
			auto id = worker.reserve_snapshot(context); if (!id) { continue; } worker.offer_snapshot_chunk(*id, 0, "image", true); Token eof = 0;
			for (unsigned turn = 0; turn < 200 && !eof; ++turn) { worker.run_one({0, 100}); worker.take_actions(); if (auto view = worker.validation_chunk()) { if (view->verified_eof) { eof = view->chunk; } worker.consume_validation(*id, view->chunk); } }
			worker.validation_succeeded(*id, eof); io.syncs_until_failure = fault + 1; worker.request_install(*id);
			for (unsigned turn = 0; turn < 200 && !worker.fenced(); ++turn) { worker.run_one({0, 100}); worker.take_actions(); }
			check(worker.fenced() && !worker.snapshot_activation() && !worker.take_snapshot_result() && worker.accounting()->tainted, "bundle sealing and both publication barriers fence without activation or success on uncertainty");
		}
		{
			FaultIO io(directory.path); Worker worker(io, SnapshotFixture::fixed(), SnapshotFixture::quota(), limits(), compact); std::string image;
			worker.recover([&](auto& reader) { image.resize(static_cast<std::size_t>(reader.descriptor().length)); reader.read_at(0, std::span<char>(image.data(), image.size())); });
			while (!worker.ready()) { worker.run_one({0, 100}); }
			check(!worker.fenced() && (fault == 3 ? image == "image" && worker.base_index() == 1 && worker.committed() == 1 : image.empty() && worker.base_index() == 0 && worker.committed() == 0), "reopen selects the exact old or renamed new frontier after each publication failure boundary");
		}
	}
}

// Each storage step of an incoming install moves its position (Worker::snapshot_position), on sync
// and async storage: each 64 KiB read back and each step past validation (docs/mechanisms/snapshot-progress.md).
void install_position(bool async) {
	const std::string name = std::string("install-position ") + (async ? "async" : "sync");
	const std::string image(64 * 65536, 'p');
	SnapshotFixture fixture(std::string("install-position-") + (async ? "async" : "sync"), SnapshotLimits{7, image.size()}, {{64u << 20, 4096}, {16 * 1024, 3}, {32u << 20, 4}, 8, 3}, true, async);
	auto& worker = fixture.worker;
	auto id = worker.reserve_snapshot(fixture.context(image)); if (!id) { check(false, name + ": the fixture reserves its incoming image"); return; }
	fixture.send(*id, image);
	auto position = worker.snapshot_position(*id); unsigned moves = 0; Token eof = 0;
	auto observe = [&] { auto now = worker.snapshot_position(*id); if (now && now != position) { ++moves; } position = now; };
	auto at = [&] { return worker.snapshot_position(*id).value_or(0); };
	const auto received = at();
	const auto reads = fixture.io.payload_reads;
	for (unsigned turn = 0; turn < 2000 && !eof; ++turn) {
		fixture.pump(); observe();
		if (auto view = worker.validation_chunk()) { if (view->verified_eof) { eof = view->chunk; } worker.consume_validation(*id, view->chunk); }
	}
	const auto read = fixture.io.payload_reads - reads;
	const auto verified = at() - received;
	std::cerr << name << ": " << read << " readback reads, the position moved " << moves << " times, by " << verified << "\n";
	// One step each: the last chunk's write, the application's seal, the verification's open, each
	// read back, the verification's end.
	check(verified == read + 4, name + ": the position counts the verification's steps, none more: " + std::to_string(verified) + " for " + std::to_string(read) + " reads");
	check(read >= 64 && moves >= read, name + ": the position moves at each 64 KiB read back: " + std::to_string(moves) + " moves, " + std::to_string(read) + " reads");
	check(eof && worker.validation_succeeded(*id, eof) == ValidationAck::Accepted, name + ": the fixture validates its image"); worker.request_install(*id);
	moves = 0; const auto validated = at();
	for (unsigned turn = 0; turn < 2000 && !worker.snapshot_activation(); ++turn) { fixture.pump(); observe(); }
	std::cerr << name << ": past validation the position moved by " << at() - validated << "\n";
	check(at() - validated == 6, name + ": the position counts the six steps past validation, none more: " + std::to_string(at() - validated));
	// Cutover, the bundle's encoding, its begin, chunk and seal, the publication.
	check(worker.snapshot_activation() && moves >= 6, name + ": the position moves at each step past validation: " + std::to_string(moves));
	if (auto activation = worker.snapshot_activation()) { worker.snapshot_activated(*id, activation->token); }
	for (unsigned turn = 0; turn < 100 && worker.busy(); ++turn) { fixture.pump(); }
	auto result = worker.take_snapshot_result();
	check(result && result->reason == SnapshotReason::Installed, name + ": the install completes");
}

// Track C, T4 through Workers: voter 3 loses its disk and returns as incarnation 4. The
// leader adds 4 as a learner, 4 installs the leader's image through real snapshot
// channels, catches up, and is promoted in place of 3, which the core then removes; 4's
// store reopens with the membership in force.
void worker_rejoin_by_install() {
	struct Node {
		std::shared_ptr<SnapshotFixture::Directory> directory; std::shared_ptr<FaultIO> owned_io; Worker worker; SnapshotChannel transfer;
		std::deque<Receive> messages; std::string application, candidate; Token eof = 0; bool dead = false;
		Node(NodeId id, FixedConfiguration config) : directory(std::make_shared<SnapshotFixture::Directory>("rejoin-" + std::to_string(id))), owned_io(std::make_shared<FaultIO>(directory->path)),
			worker(owned_io, config, {{1024ull * 1024 * 1024, 4096}, {16 * 1024, 3}, {256ull * 1024 * 1024, 4}, 8, 3}, limits(), compact, {4, 1, false, false}, SnapshotLimits{7, 1 << 20}), transfer(worker) {
			kronuz::journal::Identity identity{}; identity[0] = static_cast<char>('r' + id); worker.create(identity);
			for (unsigned turn = 0; turn < 100 && !worker.ready(); ++turn) { worker.run_one({0, 100}); if (auto job = worker.take_io_operation()) { kronuz::journal::drive_synchronously(*job); } }
			worker.try_submit(Start{}); worker.take_actions();
		}
	};
	auto founding = [](NodeId id) { auto c = SnapshotFixture::fixed(); c.local = id; c.voters = {1, 2, 3}; return c; };
	std::map<NodeId, std::unique_ptr<Node>> nodes;
	for (NodeId id : {1u, 2u, 3u}) { nodes.emplace(id, std::make_unique<Node>(id, founding(id))); }
	auto& leader = *nodes.at(1);
	const std::string image = "image";
	auto drain = [&](Node& node) {
		for (const auto& action : node.worker.take_actions()) {
			if (auto range = std::get_if<Committed>(&action)) {
				for (const auto& entry : range->entries) { if (entry.kind == EntryKind::Command) { node.application += "/" + entry.payload; } }
				node.worker.applied({range->entries.back().index});
			}
			if (auto send = std::get_if<Send>(&action)) {
				auto to = nodes.find(send->peer);
				if (to != nodes.end() && !to->second->dead && !node.dead) { to->second->messages.push_back({node.worker.configuration().local, send->message}); }
			}
		}
	};
	Identity a{}, b{}; a[0] = 'l'; b[0] = 'j';
	std::optional<CheckpointId> capture; bool offered = false, added = false, promoted = false;
	RequestId request = 5000;
	auto membership_has = [&](Node& n, NodeId id, MemberRole role) { auto m = n.worker.membership(); auto x = m ? find_member(*m, id) : nullptr; return x && x->role == role; };
	for (unsigned turn = 0; turn < 60000; ++turn) {
		const std::uint64_t clock = 100 + turn / 20;
		for (auto& [id, node] : nodes) {
			if (node->dead) { continue; }
			if (!node->messages.empty() && node->worker.try_submit(node->messages.front()) == SubmitResult::Accepted) { node->messages.pop_front(); }
			node->worker.run_one({clock, id == 1 ? 100u : 200u});
			if (auto job = node->worker.take_io_operation()) { kronuz::journal::drive_synchronously(*job); }
			drain(*node);
		}
		// Node 3's disk is lost once the group commits; the leader checkpoints with its image.
		if (!nodes.at(3)->dead && leader.worker.applied_index() >= 1 && leader.worker.role() == Role::Leader) { nodes.at(3)->dead = true; }
		if (nodes.at(3)->dead && !capture && leader.worker.applied_index() >= 1) {
			capture = leader.worker.reserve_checkpoint(image.size());
			if (capture) { leader.worker.attach_capture(*capture, {leader.worker.applied_index(), 1, leader.worker.term()}); }
		}
		if (capture && !offered && leader.worker.offer_application_chunk(*capture, image, true) == SubmitResult::Accepted) { offered = true; leader.application = image; }
		// Node 3 returns as incarnation 4, a joiner, and the leader adds it as a learner.
		if (offered && leader.worker.base_index() >= 1 && !added) {
			if (!nodes.count(4)) {
				auto joiner = SnapshotFixture::fixed(); joiner.local = 4; joiner.voters.clear();
				nodes.emplace(4, std::make_unique<Node>(4, joiner));
				leader.transfer.register_session({4, a, b}); nodes.at(4)->transfer.register_session({1, b, a});
			}
			Membership with4 = *leader.worker.membership(); with4.members.push_back({4, 4, MemberRole::Learner}); with4.next_incarnation = 5;
			if (leader.worker.try_submit(ChangeMembership{++request, with4}) == SubmitResult::Accepted) { added = true; }
		}
		if (added) {
			auto& joiner = *nodes.at(4);
			leader.transfer.run_one({clock, 100}); joiner.transfer.run_one({clock, 200});
			auto wire = [&](Node& from, Node& to, TrustedSession session) {
				auto output = from.transfer.outbound(); if (!output) { return; }
				auto input = to.transfer.receive(session, output->bytes);
				if (input.consumed) { from.transfer.consume_output(output->token, input.consumed); }
			};
			wire(leader, joiner, {1, b, a}); wire(joiner, leader, {4, a, b});
			if (auto view = joiner.worker.validation_chunk()) {
				joiner.candidate.append(view->bytes.data(), view->bytes.size());
				joiner.worker.consume_validation(view->snapshot, view->chunk);
				if (view->verified_eof) { joiner.eof = view->chunk; joiner.worker.validation_succeeded(view->snapshot, view->chunk); }
			}
			if (auto activation = joiner.worker.snapshot_activation()) { joiner.application = std::move(joiner.candidate); joiner.worker.snapshot_activated(activation->snapshot, activation->token); }
			// Once 4 holds the image and the leader can change again, promote it in place of 3.
			if (!promoted && joiner.worker.base_index() >= 1 && membership_has(leader, 4, MemberRole::Learner) && turn % 50 == 0) {
				Membership replace = *leader.worker.membership();
				for (auto& x : replace.members) { if (x.incarnation == 4) { x.role = MemberRole::Voter; } }
				replace.leaving = 3;
				leader.worker.try_submit(ChangeMembership{++request, replace});
			}
			promoted = membership_has(leader, 4, MemberRole::Voter);
			if (promoted && !find_member(*leader.worker.membership(), 3) && joiner.worker.applied_index() == leader.worker.applied_index() && !joiner.worker.busy()) { break; }
		}
		if (leader.worker.fenced()) { break; }
	}
	auto& joiner = nodes.count(4) ? *nodes.at(4) : leader;
	check(added && joiner.worker.base_index() >= 1 && joiner.application.starts_with(image), "a returning node installs the leader's image through real snapshot channels");
	check(promoted && !find_member(*leader.worker.membership(), 3) && membership_has(joiner, 4, MemberRole::Voter), "it replaces its lost incarnation, which the core removes");
	if (!nodes.count(4)) { return; }
	auto io = nodes.at(4)->owned_io; auto keep = nodes.at(4)->directory;
	nodes.at(4)->worker.close(); while (!nodes.at(4)->worker.drained()) { nodes.at(4)->worker.run_one({0, 100}); if (auto job = nodes.at(4)->worker.take_io_operation()) { kronuz::journal::drive_synchronously(*job); } }
	nodes.erase(4);  // releases its store; its directory stays for the reopen
	auto joiner_config = SnapshotFixture::fixed(); joiner_config.local = 4; joiner_config.voters.clear();
	Worker reopened(io, joiner_config, {{1024ull * 1024 * 1024, 4096}, {16 * 1024, 3}, {256ull * 1024 * 1024, 4}, 8, 3}, limits(), compact, {4, 1, false, false}, SnapshotLimits{7, 1 << 20});
	reopened.recover([](auto&) {});
	for (unsigned turn = 0; turn < 200 && !reopened.ready(); ++turn) { reopened.run_one({0, 100}); if (auto job = reopened.take_io_operation()) { kronuz::journal::drive_synchronously(*job); } }
	auto m = reopened.membership();
	check(reopened.ready() && m && find_member(*m, 4) && find_member(*m, 4)->role == MemberRole::Voter, "the returned node's store reopens with the membership in force");
}
