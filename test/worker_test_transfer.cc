// Worker's snapshot sources and transfers: owned sources, verification progress, windows, legacy export, channel validation and the codec
#include "worker_test_support.h"

using namespace worker_test_detail;

void owned_snapshot_sources() {
	std::optional<SourceInfo> foreign_source;
	for (auto [length, fault] : std::array<std::pair<std::size_t, unsigned>, 9>{{{0, 0}, {9, 0}, {65553, 0}, {9, 1}, {9, 2}, {9, 3}, {65553, 4}, {65553, 5}, {65553, 6}}}) {
		SnapshotFixture fixture("source-" + std::to_string(length) + "-" + std::to_string(fault), SnapshotLimits{7, 100000}, SnapshotFixture::quota(), true, fault >= 5); auto& worker = fixture.worker; std::string image(length, 's');
		SnapshotChannel source_channel(worker);
		Identity local{}, remote{}; local[0] = 'l'; remote[0] = 'r';
		TrustedSession source_session{2, local, remote};
		if (fault >= 5) { source_channel.register_session(source_session); }
		auto id = worker.reserve_snapshot(fixture.context(image)); if (!id) { check(false, "source fixture reserves incoming publication"); continue; }
		validate_incoming(fixture, *id, image); worker.request_install(*id);
		for (unsigned turn = 0; turn < 200 && !worker.snapshot_activation(); ++turn) { fixture.pump(); }
		auto activation = worker.snapshot_activation(); if (!activation) { check(false, "source fixture publishes candidate"); continue; }
		worker.snapshot_activated(*id, activation->token);
		for (unsigned turn = 0; turn < 100 && worker.busy(); ++turn) { fixture.pump(); } worker.take_snapshot_result();
		fixture.io.fail_read = fault == 1 || fault == 2; fixture.io.read_failure_after = fault == 2; fixture.io.corrupt_payload_read = fault == 3;
		std::map<NodeId, Receive> responses; unsigned contacts = 0;
		auto drain = [&] {
			for (const auto& action : worker.take_actions()) {
				if (auto committed = std::get_if<Committed>(&action)) { worker.applied({committed->entries.back().index}); }
				if (auto send = std::get_if<Send>(&action)) {
					if (auto pre = std::get_if<PreVoteRequest>(&send->message); pre && send->peer == 3) { responses.insert_or_assign(3, Receive{3, PreVoteResponse{pre->term - 1, pre->term, true}}); }
					if (auto pre = std::get_if<PreVoteRequest>(&send->message); pre && send->peer == 3) { responses.insert_or_assign(3, Receive{3, PreVoteResponse{pre->term - 1, pre->term, true}}); }
			if (auto vote = std::get_if<VoteRequest>(&send->message); vote && send->peer == 3) { responses.insert_or_assign(3, Receive{3, VoteResponse{vote->term, true}}); }
					if (auto append = std::get_if<AppendRequest>(&send->message)) {
						if (send->peer == 3) { auto matched = append->previous + append->entries.size(); responses.insert_or_assign(3, Receive{3, AppendResponse{append->term, append->rpc, true, matched, matched + 1, append->read_probe}}); }
						else if (!append->previous && append->entries.empty()) { ++contacts; }
						else { responses.insert_or_assign(2, Receive{2, AppendResponse{append->term, append->rpc, false, 0, 1, append->read_probe}}); }
					}
				}
			}
		};
		std::uint64_t source_clock = 0;
		auto pump = [&](std::uint64_t now) {
			source_clock = std::max(source_clock, now);
			if (!responses.empty()) { auto next = responses.begin(); if (worker.try_submit(next->second) == SubmitResult::Accepted) { responses.erase(next); } }
			worker.run_one({source_clock, 100});
			if (auto job = worker.take_io_operation()) {
				if (fault >= 5 && std::dynamic_pointer_cast<kronuz::journal::ArtifactRead>(job)) {
					job->submitted(); auto outcome = kronuz::journal::detail::execute_primitive(job->io(), job->request());
					if (fault == 6) { worker.close(); }
					source_channel.session_closed(source_session);
					check(!source_channel.session_open(source_session) && !worker.source_chunk(), "channel disconnect cancels a source with an accepted verification original");
					auto debt = worker.accounting()->outstanding;
					for (unsigned wait = 0; wait < 20; ++wait) { worker.run_one({source_clock, 100}); check(!job->done() && worker.accounting()->outstanding == debt, "source disconnect retains authentic completion and debt"); }
					check(job->complete(std::move(outcome)), "disconnected source original settles exactly once");
					kronuz::journal::drive_synchronously(*job);
					worker.run_one({source_clock, 100});
					check(!worker.fenced() && !worker.source_chunk(), "disconnected verifier never resumes a destroyed consumer");
					if (fault == 5) { worker.close(); }
				} else { kronuz::journal::drive_synchronously(*job); }
			}
			drain();
		};
		worker.try_submit(Tick{100, 100}); drain();
		if (fault >= 5) {
			for (unsigned turn = 0; turn < 10000 && !worker.closing(); ++turn) { pump(100 + turn / 10); }
			check(worker.closing(), "source regression reaches accepted verification disconnect");
			for (unsigned turn = 0; turn < 10000 && !worker.drained(); ++turn) { worker.run_one({source_clock, 100}); }
			check(worker.drained() && !worker.fenced(), "disconnected source completes bounded terminal retirement");
			continue;
		}
		if (fault == 4) {
			auto reads = fixture.io.payload_reads; bool canceled = false;
			for (unsigned turn = 0; turn < 1000 && !canceled; ++turn) { pump(100 + turn / 10); if (fixture.io.payload_reads > reads) { canceled = worker.source_peer_failed(2) == ValidationAck::Accepted; } }
			auto after = fixture.io.payload_reads; auto now = source_clock; for (unsigned turn = 0; turn < 30; ++turn) { pump(now); }
			check(canceled && !worker.snapshot_source() && !worker.fenced() && fixture.io.payload_reads == after, "peer cancellation during source verification releases IO ownership and retains its failure across busy callbacks"); continue;
		}
		for (unsigned turn = 0; turn < 1000 && !worker.snapshot_source(); ++turn) { pump(100 + turn / 10); }
		auto source = worker.snapshot_source();
		if (fault) { check(worker.fenced() && !source, "source metadata/read failures and checksum corruption fence before transmission"); continue; }
		check(source && source->peer == 2 && source->descriptor.application_bytes == length && source->descriptor.application_format == 7 && source->key.boundary == LogBoundary{1, 1} && worker.committed() == 2, "owned source binds completed incoming format, publication, flight and healthy peer commitment");
		if (!source) { continue; }
		if (foreign_source) { check(worker.source_failed(foreign_source->source) == ValidationAck::Stale && worker.consume_source(foreign_source->source, 1) == ValidationAck::Stale && !worker.fenced(), "foreign source callbacks cannot consume or fence another owner"); }
		foreign_source = source;
		std::string actual; bool final = false, held = false; Token previous = 0;
		for (unsigned turn = 0; turn < 1000 && !final; ++turn) {
			pump(250 + turn / 10); auto chunk = worker.source_chunk(); if (!chunk) { continue; }
			check(chunk->offset == actual.size() && chunk->chunk > previous && chunk->bytes.size() <= 65536, "owned source has exact bounded offsets and distinct monotonic chunk tokens");
			if (!held) {
				auto incoming_context = fixture.context("incoming"); incoming_context.leader_term = worker.term(); incoming_context.authenticated_peer = 3;
				auto incoming = worker.reserve_snapshot(incoming_context); check(incoming.has_value(), "outbound source and incoming replacement use independent owned slots");
				if (incoming) { worker.offer_snapshot_chunk(*incoming, 0, "incoming", true); for (unsigned prepare = 0; prepare < 100 && !worker.validation_chunk(); ++prepare) { pump(300 + prepare); } }
				auto reads = fixture.io.payload_reads, scans = fixture.io.scans; auto token = chunk->chunk; auto data = std::string(chunk->bytes.data(), chunk->bytes.size()); auto before_contacts = contacts; bool proposed = false;
				for (unsigned wait = 0; wait < 60; ++wait) { if (!proposed) { proposed = worker.try_submit(Propose{799, "more"}) == SubmitResult::Accepted; } worker.try_submit(Read{800 + wait}); pump(400 + wait * 20); }
				check(incoming && worker.validation_chunk() && worker.snapshot_buffer_capacity() == 131072 && proposed && worker.committed() == 3, "held inbound and outbound views permit healthy voter commitment and bounded independent mailboxes");
				if (incoming) { worker.cancel_snapshot(*incoming); worker.take_snapshot_result(); }
				for (unsigned pending = 0; pending < 30 && worker.try_submit(Read{1700}) != SubmitResult::Accepted; ++pending) { pump(1600); }
				auto held_reads = fixture.io.payload_reads, held_scans = fixture.io.scans;
				for (unsigned pending = 0; pending < 30; ++pending) { worker.run_one({1600 + pending, 100}); }
				check(fixture.io.scans > held_scans && fixture.io.payload_reads == held_reads && worker.source_chunk() && worker.try_submit(Read{1701}) == SubmitResult::Busy, "held ordinary output and source view continue reclamation without rereading"); drain();
				auto same = worker.source_chunk(); check(same && same->chunk == token && std::string(same->bytes.data(), same->bytes.size()) == data && fixture.io.payload_reads == reads && fixture.io.scans > scans && contacts > before_contacts, "held source mailbox preserves bytes while timers and reclamation continue"); held = true;
			}
			actual.append(chunk->bytes.data(), chunk->bytes.size()); final = chunk->final; previous = chunk->chunk;
			check(worker.consume_source(source->source, chunk->chunk + 1000000) == ValidationAck::Stale && worker.consume_source(source->source, chunk->chunk) == ValidationAck::Accepted && worker.consume_source(source->source, chunk->chunk) == ValidationAck::Stale, "only exact unconsumed source token advances output");
		}
		check(final && actual == image && worker.snapshot_source() && !worker.source_chunk() && !worker.fenced(), "verified source streams complete image and distinct final EOF while retaining flight");
		check(worker.source_failed(source->source) == ValidationAck::Accepted, "owned source failure is accepted independently of output");
		for (unsigned turn = 0; turn < 30; ++turn) { pump(1500); }
		check(worker.consume_source(source->source, previous) == ValidationAck::Stale && !worker.fenced(), "released source rejects obsolete callbacks without fencing");
	}
}

// A source whose verification outlasts snapshot_timeout, each chunk well inside it, streams in its
// first flight: every verified chunk stamps the flight (docs/mechanisms/snapshot-progress.md).
void source_verification_progress(bool async) {
	const std::string name = async ? "async" : "sync";
	constexpr Timing timing{20, 40, 100, 200, 500};
	const std::string image(64 * 65536, 'v');
	SnapshotFixture fixture("verify-progress-" + name, SnapshotLimits{7, image.size()}, {{64u << 20, 4096}, {16 * 1024, 3}, {32u << 20, 4}, 8, 3}, true, async, timing);
	auto& worker = fixture.worker;
	auto id = worker.reserve_snapshot(fixture.context(image)); if (!id) { check(false, name + ": the fixture reserves its incoming image"); return; }
	fixture.send(*id, image); Token eof = 0;
	for (unsigned turn = 0; turn < 2000 && !eof; ++turn) {
		fixture.pump(); if (auto view = worker.validation_chunk()) { if (view->verified_eof) { eof = view->chunk; } worker.consume_validation(*id, view->chunk); }
	}
	check(eof && worker.validation_succeeded(*id, eof) == ValidationAck::Accepted, name + ": the fixture validates its image"); worker.request_install(*id);
	for (unsigned turn = 0; turn < 2000 && !worker.snapshot_activation(); ++turn) { fixture.pump(); }
	auto activation = worker.snapshot_activation(); if (!activation) { check(false, name + ": the fixture publishes its image"); return; }
	worker.snapshot_activated(*id, activation->token);
	for (unsigned turn = 0; turn < 100 && worker.busy(); ++turn) { fixture.pump(); } worker.take_snapshot_result();
	// Node 3 votes and follows; node 2 refuses every append, so it needs the image.
	std::map<NodeId, Receive> responses; std::uint64_t clock = 100, needed = 0; int timed_out = 0;
	auto drain = [&] {
		for (const auto& action : worker.take_actions()) {
			if (auto committed = std::get_if<Committed>(&action)) { worker.applied({committed->entries.back().index}); }
			if (auto need = std::get_if<SnapshotNeeded>(&action); need && need->peer == 2 && !needed) { needed = clock; }
			if (auto released = std::get_if<SnapshotReleased>(&action); released && released->reason == SnapshotReleaseReason::TimedOut) { ++timed_out; }
			if (auto send = std::get_if<Send>(&action)) {
				if (auto pre = std::get_if<PreVoteRequest>(&send->message); pre && send->peer == 3) { responses.insert_or_assign(3, Receive{3, PreVoteResponse{pre->term - 1, pre->term, true}}); }
				if (auto vote = std::get_if<VoteRequest>(&send->message); vote && send->peer == 3) { responses.insert_or_assign(3, Receive{3, VoteResponse{vote->term, true}}); }
				if (auto append = std::get_if<AppendRequest>(&send->message)) {
					if (send->peer == 3) { auto matched = append->previous + append->entries.size(); responses.insert_or_assign(3, Receive{3, AppendResponse{append->term, append->rpc, true, matched, matched + 1, append->read_probe}}); }
					else { responses.insert_or_assign(2, Receive{2, AppendResponse{append->term, append->rpc, false, 0, 1, append->read_probe}}); }
				}
			}
		}
	};
	auto pump = [&] {
		if (!responses.empty()) { auto next = responses.begin(); if (worker.try_submit(next->second) == SubmitResult::Accepted) { responses.erase(next); } }
		worker.run_one({clock, 100});
		if (auto job = worker.take_io_operation()) { kronuz::journal::drive_synchronously(*job); }
		drain();
	};
	worker.try_submit(Tick{clock, 100}); drain();
	// 25 ms of clock per turn; the verification reads one chunk in a turn at most.
	auto reads = fixture.io.payload_reads; std::uint64_t last_read = 0, gap = 0;
	for (unsigned turn = 0; turn < 20000 && !worker.snapshot_source(); ++turn) {
		clock += 25; pump();
		if (needed && fixture.io.payload_reads != reads) { if (last_read) { gap = std::max(gap, clock - last_read); } last_read = clock; }
		reads = fixture.io.payload_reads;
	}
	const auto took = worker.snapshot_source() ? clock - needed : 0;
	std::cerr << "verify-progress " << name << ": verified in " << took << " ms, chunks at most " << gap << " ms apart, " << timed_out << " timed out\n";
	check(worker.snapshot_source().has_value(), name + ": the verified source streams");
	check(took >= 3 * timing.snapshot_timeout, name + ": verifying the source takes at least 3x snapshot_timeout: " + std::to_string(took) + " ms");
	check(gap && gap < timing.snapshot_timeout, name + ": each verified chunk within snapshot_timeout of the last: " + std::to_string(gap) + " ms");
	check(timed_out == 0, name + ": no flight ends TimedOut while its source verifies");
}

// D18: a window of chunks in flight beats stop-and-wait, and the receiver's timeout
// measures inactivity, so a transfer longer than the timeout completes.
void windowed_snapshot_transfer() {
	auto stop_and_wait = binary_transfer_integration(1048576, 0, false, false, 1, 60000, 8); auto windowed = binary_transfer_integration(1048576, 0, false, false, 16, 60000, 8);
	check(windowed * 4 < stop_and_wait * 3, "over an 8-turn round trip, a 16-chunk window sends an image in under three quarters of stop-and-wait's turns");
	binary_transfer_integration(1048576, 0, false, true, 16);
	for (unsigned mode : {1u, 3u}) { binary_transfer_integration(1048576, mode, false, false, 16); }
	binary_transfer_integration(4u << 20, 0, false, false, 1, 4);
	SnapshotFixture::Directory directory("snapshot-window-bounds");
	for (std::uint32_t window : {0u, 257u}) {
		bool rejected = false;
		try { FaultIO io(directory.path); Worker worker(io, SnapshotFixture::fixed(), SnapshotFixture::quota(), limits(), compact, {4, 1}, SnapshotLimits{7, 100000, window}); }
		catch (const std::invalid_argument&) { rejected = true; }
		check(rejected, "a snapshot window outside 1..256 chunks is rejected");
	}
	std::cout << "windowed snapshots: " << windowed << " turns against " << stop_and_wait << " stop-and-wait\n";
}

void legacy_source_export_rejection() {
	SnapshotFixture::Directory directory("legacy-source-export"); auto fixed = SnapshotFixture::fixed();
	{
		FaultIO io(directory.path); kronuz::journal::Store store(io, SnapshotFixture::quota(), 1024); kronuz::journal::Identity identity{}; identity[0] = 'v'; store.create(identity); while (!store.inventory_step(1).complete) {}
		auto initialization = encode_initialization(fixed); auto append = store.reserve_append(kronuz::journal::AdmissionClass::Control, initialization.size()); store.append(*append, initialization);
		auto replacement = store.reserve_replacement(5, checkpoint_detail::maximum_size(limits())); store.begin_artifact(*replacement, kronuz::journal::ArtifactPart::Application); store.write_chunk(*replacement, "image"); auto application = store.finish_artifact(*replacement);
		RecoveredState state{fixed, {1, 1, 1}, 1, 1, {}, 1}; auto bundle = encode_checkpoint(state, 1, application, limits());
		store.begin_artifact(*replacement, kronuz::journal::ArtifactPart::Bundle); store.write_chunk(*replacement, bundle); store.finish_artifact(*replacement); store.publish(*replacement, 1);
	}
	FaultIO io(directory.path); Worker worker(io, fixed, SnapshotFixture::quota(), limits(), compact, {4, 1}, SnapshotLimits{7, 100000}); std::string restored;
	worker.recover([&](auto& reader) { std::array<char, 5> bytes{}; reader.read_at(0, bytes); restored.assign(bytes.data(), bytes.size()); }); for (unsigned turn = 0; turn < 100 && !worker.ready(); ++turn) { worker.run_one({0, 100}); }
	std::map<NodeId, Receive> responses; unsigned needed = 0; bool exported = false;
	auto drain = [&] { for (const auto& action : worker.take_actions()) {
		if (std::holds_alternative<SnapshotNeeded>(action)) { ++needed; }
		if (auto committed = std::get_if<Committed>(&action)) { worker.applied({committed->entries.back().index}); }
		if (auto send = std::get_if<Send>(&action)) {
			if (auto pre = std::get_if<PreVoteRequest>(&send->message); pre && send->peer == 3) { responses.insert_or_assign(3, Receive{3, PreVoteResponse{pre->term - 1, pre->term, true}}); }
			if (auto vote = std::get_if<VoteRequest>(&send->message); vote && send->peer == 3) { responses.insert_or_assign(3, Receive{3, VoteResponse{vote->term, true}}); }
			if (auto append = std::get_if<AppendRequest>(&send->message)) { auto matched = append->previous + append->entries.size(); responses.insert_or_assign(send->peer, Receive{send->peer, AppendResponse{append->term, append->rpc, send->peer == 3, send->peer == 3 ? matched : 0, send->peer == 3 ? matched + 1 : 1, append->read_probe}}); }
		}
	} };
	worker.try_submit(Start{}); drain();
	for (unsigned turn = 0; turn < 1000; ++turn) {
		if (!responses.empty()) { auto next = responses.begin(); if (worker.try_submit(next->second) == SubmitResult::Accepted) { responses.erase(next); } }
		worker.run_one({100 + turn / 5, 100}); drain(); exported |= worker.snapshot_source().has_value();
	}
	check(restored == "image" && worker.role() == Role::Leader && worker.committed() == 2 && needed >= 2 && !exported && !worker.fenced(), "actual legacy v1 recovery cannot label or export unknown format under current snapshot policy");
}

void binary_channel_validation() {
	for (unsigned branch = 0; branch < 10; ++branch) {
		SnapshotFixture fixture("channel-validation-" + std::to_string(branch)); SnapshotChannel channel(fixture.worker);
		Identity local{}, remote{}; local[0] = 'l'; remote[0] = 'r'; TrustedSession session{2, local, remote}; channel.register_session(session);
		auto context = fixture.context("data"); auto fixed = fixture.worker.configuration(); TransferEnvelope envelope{fixed.cluster, fixed.configuration, remote, local, 2, 1, {1, 17, {1, 1}}};
		auto bytes = encode_transfer(TransferKind::Begin, envelope, encode_snapshot(context.descriptor, *fixture.worker.snapshot_policy()));
		auto frontier = fixture.worker.storage_frontier(); auto used = fixture.worker.accounting()->used;
		if (branch < 8) {
			std::array<std::size_t, 8> offsets{0, 8, 12, 16, 32, 48, 64, 80}; bytes[offsets[branch]] ^= static_cast<char>(255);
			auto result = channel.receive(session, std::span<const char>(bytes.data(), bytes.size()));
			check(result.result == TransferReceive::Closed && !fixture.worker.fenced() && fixture.worker.accounting()->used == used && fixture.worker.storage_frontier().generation == frontier.generation && !channel.incoming_snapshot(), "malformed or unbound Begin closes only its session before storage reservation"); continue;
		}
		for (char byte : bytes) { auto result = channel.receive(session, std::span<const char>(&byte, 1)); check(result.consumed == 1 && result.result == TransferReceive::Accepted, "single-byte fragmented Begin stays bounded and correlated"); }
		auto id = channel.incoming_snapshot(); check(id.has_value(), "complete Begin owns receiver replacement"); auto reserved = fixture.worker.accounting()->outstanding;
		auto result = channel.receive(session, std::span<const char>(bytes.data(), bytes.size()));
		check(result.result == TransferReceive::Busy && result.consumed == bytes.size() && fixture.worker.accounting()->outstanding == reserved, "duplicate Begin under control pressure retains one frame and one replacement reservation");
		auto output = channel.outbound(); if (!output) { check(false, "Accepted output is retained"); continue; }
		auto token = output->token; channel.consume_output(token, 1); auto remainder = channel.outbound();
		Identity third{}; third[0] = 't'; TrustedSession other{3, local, third}; channel.register_session(other); channel.session_closed(other);
		check(channel.outbound()->token == token && channel.outbound()->bytes.size() == remainder->bytes.size(), "closing another channel cannot preempt a partially written control frame");
		channel.consume_output(token, remainder->bytes.size()); channel.run_one({0, 100}); output = channel.outbound();
		check(output && decode_transfer(std::string_view(output->bytes.data(), output->bytes.size())).kind == TransferKind::Accepted && channel.incoming_snapshot() == id && fixture.worker.accounting()->outstanding == reserved, "duplicate Begin reuses exact owned operation after control output drains");
		channel.consume_output(output->token, output->bytes.size());
		if (branch == 8) {
			auto invalid = encode_transfer(TransferKind::Chunk, envelope, transfer_chunk_body(99, 1, "data", true));
			check(channel.receive(session, std::span<const char>(invalid.data(), invalid.size())).result == TransferReceive::Closed && !fixture.worker.fenced(), "out-of-order data closes session without fencing healthy storage");
		} else {
			auto chunk = encode_transfer(TransferKind::Chunk, envelope, transfer_chunk_body(99, 0, "data", false));
			check(channel.receive(session, std::span<const char>(chunk.data(), chunk.size())).result == TransferReceive::Accepted, "first bounded chunk enters owned receiver mailbox");
			output = channel.outbound(); check(output && decode_transfer(std::string_view(output->bytes.data(), output->bytes.size())).kind == TransferKind::Credit, "credit follows mailbox acceptance without claiming durability");
			channel.consume_output(output->token, output->bytes.size()); auto final = encode_transfer(TransferKind::Chunk, envelope, transfer_chunk_body(100, 4, "", true));
			check(channel.receive(session, std::span<const char>(final.data(), final.size())).result == TransferReceive::Busy && !channel.outbound(), "busy receiver consumes no final input and creates no credit");
			for (unsigned turn = 0; turn < 30 && !channel.outbound(); ++turn) { fixture.pump(); channel.run_one({0, 100}); }
			check(channel.outbound().has_value(), "retained final frame retries after mailbox storage drains"); channel.session_closed(session);
		}
		channel.run_one({0, 100}); check(!channel.incoming_snapshot() && !fixture.worker.pending_snapshot_result() && !fixture.worker.fenced(), "session loss cancels legal staging and drains its correlated terminal result");
	}
}

// A peer's frames that are malformed, unbound, or out of protocol close only its session;
// frames that name no transfer in progress are accepted and ignored.
void hostile_transfer_frames() {
	SnapshotFixture fixture("hostile-frames"); SnapshotChannel channel(fixture.worker);
	Identity local{}, remote{}, other{}; local[0] = 'l'; remote[0] = 'r'; other[0] = 'o'; TrustedSession session{2, local, remote};
	auto fixed = fixture.worker.configuration(); const TransferEnvelope good{fixed.cluster, fixed.configuration, remote, local, 2, 1, {3, 17, {1, 1}}};
	auto receive = [&](const std::string& bytes) { channel.register_session(session); return channel.receive(session, std::span<const char>(bytes.data(), bytes.size())).result; };
	auto result_body = [](TransferOutcome outcome, std::uint64_t term) { std::string body(1, static_cast<char>(outcome)); body.append(7, '\0'); kronuz::journal::put64(body, term); return body; };
	std::vector<TransferEnvelope> unbound(6, good);
	unbound[0].cluster = other; unbound[1].configuration = other; unbound[2].source = 3; unbound[3].destination = 5; unbound[4].source_session = other; unbound[5].destination_session = other;
	for (const auto& envelope : unbound) { check(receive(encode_transfer(TransferKind::Accepted, envelope, {})) == TransferReceive::Closed, "a frame bound to another session closes it"); }
	auto context = fixture.context("data"); auto mismatched = good; mismatched.key.boundary = {1, 2};
	check(receive(encode_transfer(TransferKind::Begin, mismatched, encode_snapshot(context.descriptor, *fixture.worker.snapshot_policy()))) == TransferReceive::Closed, "a Begin whose key names another boundary closes the session");
	check(receive(encode_transfer(TransferKind::Chunk, good, transfer_chunk_body(9, 0, "data", true))) == TransferReceive::Closed, "a Chunk with no transfer in progress closes the session");
	check(receive(encode_transfer(TransferKind::Result, good, result_body(TransferOutcome::Installed, 0))) == TransferReceive::Closed, "a Result other than Failed needs a durable term");
	check(receive(encode_transfer(TransferKind::Result, good, result_body(TransferOutcome::Failed, 3))) == TransferReceive::Closed, "a Failed Result carries no term");
	check(receive(encode_transfer(TransferKind::Result, good, result_body(TransferOutcome::Installed, 2))) == TransferReceive::Closed, "a Result below its key's leader term closes the session");
	check(receive(encode_transfer(TransferKind::Result, good, result_body(TransferOutcome::Failed, 0))) == TransferReceive::Accepted, "a Failed Result for no sending transfer is ignored");
	for (auto outcome : {TransferOutcome::CaughtUp, TransferOutcome::Rejected}) {
		check(receive(encode_transfer(TransferKind::Result, good, result_body(outcome, 3))) != TransferReceive::Closed, "a durable CaughtUp or Rejected Result reaches the core");
	}
	check(receive(encode_transfer(TransferKind::Credit, good, transfer_chunk_body(9, 4, {}, false, true))) == TransferReceive::Accepted, "a Credit for no sending transfer is ignored");
	check(receive(encode_transfer(TransferKind::Cancel, good, {})) == TransferReceive::Accepted, "a Cancel for no receiving transfer is ignored");
	std::string magic(12, 'X'), bound("RFTXFR01", 8); kronuz::journal::put32(bound, 5);
	check(receive(magic) == TransferReceive::Closed && receive(bound) == TransferReceive::Closed, "a bad frame magic or length closes the session");
	check(throws([&] { channel.register_session({0, local, remote}); }) && throws([&] { channel.register_session({1, local, remote}); }) &&
		throws([&] { channel.register_session({2, Identity{}, remote}); }) && throws([&] { channel.register_session({2, local, Identity{}}); }), "a session needs a peer other than itself and both identities");
	check(throws([&] { channel.consume_output(1, 1); }), "consuming output that was never produced is refused");
	check(throws([&] { SnapshotChannel zero(fixture.worker, 0); }), "a transfer timeout of zero is refused");
	// A version this build does not read, in the frame or a record it carries, is a refused frame
	// naming it (hello.md, Received versions): the session closes and the Worker never fences.
	const auto policy = *fixture.worker.snapshot_policy(); auto described = context.descriptor; described.membership = fixed_membership(fixed);
	const auto rftm1 = encode_snapshot(described, policy); auto rftm3 = rftm1, rftsnp03 = rftm1;
	rftm3[rftm3.find("RFTM", 8) + 4] = 3; rftsnp03[7] = '3';
	auto rftxfr02 = encode_transfer(TransferKind::Begin, good, rftm1); rftxfr02[7] = '2';
	auto names = [](auto decode, std::string_view expect) {
		try { decode(); } catch (const kronuz::journal::Corruption& error) { return std::string_view(error.what()) == expect; } catch (...) {}
		return false;
	};
	check(decode_snapshot(rftm1, policy).membership == described.membership, "an RFTSNP02 descriptor holding RFTM1 decodes");
	check(names([&] { (void)decode_snapshot(rftm3, policy); }, "snapshot membership: unsupported RFTM3: this build reads RFTM1 through RFTM2"), "a descriptor holding RFTM3 is Corruption naming it");
	check(names([&] { (void)decode_snapshot(rftsnp03, policy); }, "snapshot descriptor: unsupported RFTSNP03: this build reads RFTSNP01 through RFTSNP02"), "an RFTSNP03 descriptor is Corruption naming it");
	check(names([&] { (void)decode_transfer(rftxfr02); }, "transfer frame: unsupported RFTXFR02: this build reads RFTXFR01 through RFTXFR01"), "an RFTXFR02 frame is Corruption naming it");
	check(receive(encode_transfer(TransferKind::Begin, good, rftm3)) == TransferReceive::Closed, "a Begin whose RFTSNP02 descriptor holds RFTM3 closes the session");
	check(receive(encode_transfer(TransferKind::Begin, good, rftsnp03)) == TransferReceive::Closed, "a Begin whose descriptor is RFTSNP03 closes the session");
	check(receive(rftxfr02) == TransferReceive::Closed, "an RFTXFR02 frame closes the session as its prefix arrives");
	check(!fixture.worker.fenced() && !channel.incoming_snapshot(), "hostile frames never fence the worker or start a transfer");
	auto accepted = encode_transfer(TransferKind::Accepted, good, {}); TrustedSession stranger{3, local, other};
	check(channel.receive(stranger, std::span<const char>(accepted.data(), accepted.size())).result == TransferReceive::Closed, "a session never registered is closed");
	channel.register_session(session); channel.session_closed(stranger); check(channel.session_open(session), "closing an unknown session leaves the others open");
	channel.run_one({50, 100}); channel.run_one({10, 100}); check(channel.session_open(session), "a tick earlier than the last is ignored");
	bool limited = false;
	for (NodeId peer = 3; peer < 3 + limits().members && !limited; ++peer) { limited = throws([&] { channel.register_session({peer, local, remote}); }); }
	check(limited && channel.channel_count() == limits().members, "channels stop at the node's member limit");
	for (NodeId peer = 3; peer < 3 + limits().members; ++peer) { channel.session_closed({peer, local, remote}); }
	bool refused = false;
	for (NodeId peer = 1000; peer < 1000 + 3 * limits().members && !refused; ++peer) {
		refused = throws([&] { channel.register_session({peer, local, remote}); }); channel.session_closed({peer, local, remote});
	}
	check(!refused && channel.channel_count() <= limits().members, "peers that came and went release their channels to later ones (M9)");
	check(receive(encode_transfer(TransferKind::Begin, good, rftm1)) == TransferReceive::Accepted, "the same Begin holding RFTM1 is accepted");
	channel.register_session(session); fixture.worker.close();
	check(channel.receive(session, std::span<const char>(accepted.data(), accepted.size())).result == TransferReceive::Closed, "a closing worker's open session is closed");
	channel.run_one({60, 100});
	check(!channel.outbound() && !channel.session_open(session) && channel.receive(session, std::span<const char>(accepted.data(), accepted.size())).result == TransferReceive::Closed,
		"a closing worker's channel sends and accepts nothing");
	channel.register_session(session); check(!channel.session_open(session), "a closing worker registers no session");
}

void channel_dispatch_and_unstarted_result() {
	for (bool unstarted : {false, true}) {
		SnapshotFixture fixture("dispatch-unstarted-" + std::to_string(unstarted), SnapshotLimits{7, 100000}, SnapshotFixture::quota(), !unstarted); SnapshotChannel channel(fixture.worker);
		Identity local{}, remote{}; local[0] = 'l'; remote[0] = 'r'; TrustedSession session{2, local, remote}; channel.register_session(session);
		auto fixed = fixture.worker.configuration(); TransferEnvelope envelope{fixed.cluster, fixed.configuration, remote, local, 2, 1, {1, 17, {1, 1}}};
		if (!unstarted) {
			auto control = encode_transfer(TransferKind::Accepted, envelope, {}); std::string joined; for (unsigned count = 0; count < 100; ++count) { joined += control; }
			auto first = channel.receive(session, std::span<const char>(joined.data(), joined.size()));
			check(first.result == TransferReceive::Accepted && first.consumed == control.size(), "one receive call dispatches one frame from arbitrarily concatenated controls");
			std::size_t consumed = first.consumed; while (consumed < joined.size()) { auto next = channel.receive(session, std::span<const char>(joined.data() + consumed, joined.size() - consumed)); check(next.result == TransferReceive::Accepted && next.consumed == control.size(), "caller retries exact remaining prefix under bounded dispatch"); consumed += next.consumed; }
			check(!fixture.worker.fenced() && !channel.incoming_snapshot() && channel.retained_bytes() == 0, "bounded concatenated dispatch retains no extra queue or storage state"); continue;
		}
		auto context = fixture.context("data"); auto begin = encode_transfer(TransferKind::Begin, envelope, encode_snapshot(context.descriptor, *fixture.worker.snapshot_policy()));
		channel.receive(session, std::span<const char>(begin.data(), begin.size())); auto id = channel.incoming_snapshot(); if (!id) { check(false, "unstarted receiver owns candidate"); continue; }
		auto accepted = channel.outbound(); channel.consume_output(accepted->token, accepted->bytes.size()); auto data = encode_transfer(TransferKind::Chunk, envelope, transfer_chunk_body(99, 0, "data", true)); channel.receive(session, std::span<const char>(data.data(), data.size()));
		for (unsigned turn = 0; turn < 200; ++turn) {
			fixture.pump(); if (auto view = fixture.worker.validation_chunk()) { auto token = view->chunk; auto final = view->verified_eof; fixture.worker.consume_validation(view->snapshot, token); if (final) { fixture.worker.validation_succeeded(view->snapshot, token); } }
			channel.run_one({0, 100}); auto output = channel.outbound(); if (!output) { continue; }
			auto frame = decode_transfer(std::string_view(output->bytes.data(), output->bytes.size()));
			if (frame.kind == TransferKind::Result) {
				auto body = frame.body.substr(8); check(frame.body[0] == static_cast<char>(TransferOutcome::Failed) && kronuz::journal::get64(body) == 0 && fixture.worker.term() == 0 && !fixture.worker.fenced(), "Busy before Start generates a healthy termless Failed result");
				SnapshotFixture::Directory directory("unstarted-result-sender"); FaultIO io(directory.path); auto configuration = fixed; configuration.local = 2;
				Worker sender(io, configuration, SnapshotFixture::quota(), limits(), compact, {4, 1}, SnapshotLimits{7, 100000}); kronuz::journal::Identity identity{}; identity[0] = 'z'; sender.create(identity); for (unsigned ready = 0; ready < 100 && !sender.ready(); ++ready) { sender.run_one({0, 100}); }
				SnapshotChannel sender_channel(sender); TrustedSession reverse{1, remote, local}; sender_channel.register_session(reverse); auto delivered = sender_channel.receive(reverse, output->bytes);
				check(delivered.result == TransferReceive::Accepted && delivered.consumed == output->bytes.size() && !sender.fenced() && sender.term() == 0, "term-zero generated result crosses real adapter without fabricating or observing a term");
				channel.consume_output(output->token, output->bytes.size()); check(channel.drained(), "unstarted rejected operation drains before channel destruction"); break;
			}
			channel.consume_output(output->token, output->bytes.size());
		}
		check(channel.drained(), "unstarted failure completes bounded owned result delivery");
	}
}

void binary_transfer_codec() {
	Identity cluster{}, configuration{}, local{}, remote{}; cluster[0] = 'c'; configuration[0] = 'f'; local[0] = 'l'; remote[0] = 'r';
	TransferEnvelope envelope{cluster, configuration, local, remote, 1, 2, {3, 5, {7, 2}}};
	SnapshotDescriptor descriptor{cluster, configuration, 0, 7, 2, 3, kronuz::journal::crc32c("abc")}; SnapshotPolicy policy{cluster, configuration, 0, 65536};
	auto bytes = encode_transfer(TransferKind::Begin, envelope, encode_snapshot(descriptor, policy)); auto decoded = decode_transfer(bytes);
	check(decoded.envelope.key == envelope.key && decode_snapshot(decoded.body, policy) == descriptor, "binary envelope preserves full snapshot correlation and descriptor");
	for (std::size_t length = 0; length < bytes.size(); ++length) { check(throws([&] { decode_transfer(std::string_view(bytes).substr(0, length)); }), "every truncated binary Begin fails closed"); }
	for (std::size_t offset : {std::size_t{0}, std::size_t{8}, std::size_t{12}, std::size_t{13}}) { auto corrupted = bytes; corrupted[offset] ^= static_cast<char>(255); check(throws([&] { decode_transfer(corrupted); }), "invalid magic, length, kind and reserved fields reject"); }
	auto chunk = encode_transfer(TransferKind::Chunk, envelope, transfer_chunk_body(8, 0, "abc", true)); check(decode_transfer(chunk).body.size() == 27, "bounded chunk framing round trips");
	chunk[transfer_header_bytes + 20] = 2; check(throws([&] { decode_transfer(chunk); }), "unknown chunk flags reject");
	check(throws([&] { encode_transfer(TransferKind::Chunk, envelope, std::string(65561, 'x')); }), "oversized frame rejects before encoding");
	auto refused = [&](auto edit, TransferKind kind = TransferKind::Cancel) { auto e = envelope; edit(e); return throws([&] { encode_transfer(kind, e, {}); }); };
	check(refused([](TransferEnvelope& e) { e.key.transfer = 0; }) && refused([](TransferEnvelope& e) { e.source = 0; }) && refused([](TransferEnvelope& e) { e.destination = 0; }) &&
		refused([](TransferEnvelope& e) { e.destination = e.source; }) && refused([](TransferEnvelope&) {}, TransferKind{0}) && refused([](TransferEnvelope&) {}, TransferKind{7}),
		"an envelope needs a valid key, two distinct peers, and a known kind");
	check(throws([&] { transfer_chunk_body(0, 0, "x", true); }) && throws([&] { transfer_chunk_body(1, 0, std::string(65537, 'x'), true); }) &&
		throws([&] { transfer_chunk_body(1, 0, "x", true, true); }), "a chunk body needs a token, at most 64 KiB, and no payload in a credit");
}

// Track C, D5 (review M3): any authenticated incarnation of the group may send a snapshot,
// to a joiner's Worker and to a founding member's from a member added later.
void snapshot_senders() {
 auto directory = std::filesystem::current_path() / ".scratch" / ("worker-senders-" + std::to_string(::getpid()));
 std::filesystem::create_directories(directory); ::chmod(directory.c_str(), 0700);
 struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{directory};
 auto reserve = [&](const char* name, FixedConfiguration config, NodeId sender) {
  auto path = directory / name; std::filesystem::create_directories(path); ::chmod(path.c_str(), 0700);
  auto io = std::make_shared<kronuz::journal::PosixIO>(path, full_flush);
  Worker worker(io, config, SnapshotFixture::quota(), limits(), compact, {4, 1, false, false}, SnapshotLimits{7, 100000});
  Identity id{}; id[0] = 'R'; worker.create(id);
  for (unsigned turn = 0; turn < 100 && !worker.ready(); ++turn) { worker.run_one({0, 100}); }
  worker.try_submit(Start{});
  std::string payload = "image";
  SnapshotContext context{sender, 1, 13, 17, {config.cluster, config.configuration, 7, 1, 1, payload.size(), kronuz::journal::crc32c(payload)}};
  bool ok = !throws([&] { (void)worker.reserve_snapshot(context); });
  worker.close(); while (!worker.drained()) { worker.run_one({0, 100}); }
  return ok;
 };
 FixedConfiguration founding = configuration(); founding.local = 2; founding.voters = {1, 2, 3};
 FixedConfiguration joiner = configuration(); joiner.local = 7; joiner.voters.clear();
 check(reserve("joiner", joiner, 1), "a joiner's Worker accepts a snapshot from a member");
 check(reserve("later", founding, 5), "a founding member's Worker accepts a snapshot from a member added later");
 check(!reserve("unauthenticated", founding, 0), "no Worker accepts a snapshot from an unauthenticated peer");
}
