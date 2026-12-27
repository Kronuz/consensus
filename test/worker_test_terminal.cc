// Worker's terminal and completion regressions: originals settled, completions appended, the channel cancelled, snapshots read back
#include "worker_test_support.h"

using namespace worker_test_detail;

void terminal_original_settlement() {
 auto directory = std::filesystem::current_path() / ".scratch" / ("worker-terminal-" + std::to_string(::getpid()));
 std::filesystem::create_directories(directory); ::chmod(directory.c_str(), 0700);
 struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{directory};
 auto io = std::make_shared<kronuz::journal::PosixIO>(directory, full_flush);
 {
  WorkerLimits scheduling; scheduling.async_appends = true;
  Worker worker(io, configuration(), admission(), limits(), compact, scheduling);
  Identity id{}; id[0] = 'S'; worker.create(id);
  while (worker.run_one({0, 100}) != TurnResult::IOPending) {}
  auto job = worker.take_io_operation();
  check(job && !job->done(), "terminal fixture owns an accepted initialization original");
  auto frontier = worker.storage_frontier(); auto debt = worker.accounting()->outstanding;
  job->submitted(); auto original = kronuz::journal::detail::execute_primitive(job->io(), job->request());
  worker.close(); worker.close();
  check(!worker.ready() && !worker.drained() && worker.try_submit(Start{}) == SubmitResult::Busy,
   "terminal close rejects protocol admission while accepted IO remains owned");
  for (unsigned turn = 0; turn < 20; ++turn) {
   check(worker.run_one({turn, 100}) == TurnResult::IOPending && worker.owns_io_operation(job) &&
    worker.storage_frontier().sequence == frontier.sequence && worker.accounting()->outstanding == debt,
    "terminal waits preserve original ownership and accounting without fabricated completion");
  }
  check(job->complete(std::move(original)), "terminal accepts original submitted completion");
  kronuz::journal::drive_synchronously(*job);
  for (unsigned turn = 0; !worker.drained() && turn < 100; ++turn) { worker.run_one({turn, 100}); }
  check(worker.drained() && !worker.owns_io_operation(job) && !worker.fenced(),
   "terminal drain follows original durable barriers and retained retirement");
 }
 Worker recovered(io, configuration(), admission(), limits(), compact); recovered.recover([](auto&) {});
 for (unsigned turn = 0; !recovered.ready() && turn < 100; ++turn) { recovered.run_one({turn, 100}); }
 check(recovered.ready(), "accepted initialization survives terminal close and reopening");
 recovered.close(); while (!recovered.drained()) { recovered.run_one({0, 100}); }
}

void terminal_checkpoint_originals() {
 for (bool publishing : {false, true}) {
  auto directory = std::filesystem::current_path() / ".scratch" /
   ("worker-terminal-checkpoint-" + std::to_string(publishing) + "-" + std::to_string(::getpid()));
  std::filesystem::create_directories(directory); ::chmod(directory.c_str(), 0700);
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{directory};
  auto io = std::make_shared<kronuz::journal::PosixIO>(directory, full_flush);
  auto capacity = kronuz::journal::AdmissionLimits{{256 * 1024, 512}, {16 * 1024, 3}, {64 * 1024, 4}, 8, 3};
  bool held = false;
  {
   Worker worker(io, configuration(), capacity, limits(), compact, {16, 128, false, true});
   Identity id{}; id[0] = 'P'; worker.create(id);
   auto pump = [&] {
    worker.run_one({100, 100});
    if (auto job = worker.take_io_operation()) { kronuz::journal::drive_synchronously(*job); }
    for (auto &action : worker.take_actions()) {
     if (auto range = std::get_if<Committed>(&action)) { worker.applied({range->entries.back().index}); }
    }
   };
   for (unsigned turn = 0; turn < 500 && !worker.ready(); ++turn) { pump(); }
   worker.try_submit(Start{}); worker.try_submit(Tick{100, 100});
   bool asked = false;
   for (unsigned turn = 0; turn < 500 && worker.applied_index() < 1; ++turn) { request_noop(worker, asked); pump(); }
   auto checkpoint = worker.reserve_checkpoint(16); check(bool(checkpoint), "terminal checkpoint owns replacement capacity");
   if (!checkpoint) { continue; }
   worker.attach_capture(*checkpoint, {70, 1, worker.term()}); worker.offer_application_chunk(*checkpoint, "image", true);
   for (unsigned turn = 0; turn < 1000 && !held; ++turn) {
    worker.run_one({100, 100});
    if (auto job = worker.take_io_operation()) {
     auto target = publishing ? bool(std::dynamic_pointer_cast<kronuz::journal::StorePublication>(job)) :
      bool(std::dynamic_pointer_cast<kronuz::journal::StoreArtifactOperation>(job));
     if (target) {
      held = true; auto debt = worker.accounting()->outstanding; auto frontier = worker.storage_frontier();
      job->submitted(); auto original = kronuz::journal::detail::execute_primitive(job->io(), job->request());
      worker.close();
      for (unsigned wait = 0; wait < 20; ++wait) {
       check(worker.run_one({1000, 100}) == TurnResult::IOPending && !worker.drained() &&
        worker.owns_io_operation(job) && worker.accounting()->outstanding == debt &&
        worker.storage_frontier().generation == frontier.generation,
        "terminal checkpoint retains original barriers, pins and quota until completion");
      }
      check(job->complete(std::move(original)), "terminal checkpoint reaps original completion");
     }
     kronuz::journal::drive_synchronously(*job);
    }
    if (!held) { worker.take_actions(); }
   }
   check(held, "terminal fixture reaches accepted preparation or publication");
   for (unsigned turn = 0; turn < 1000 && !worker.drained(); ++turn) { worker.run_one({100, 100}); }
   check(worker.drained() && !worker.fenced() && worker.take_actions().empty(),
    "terminal checkpoint drains without fabricating publication or installation acknowledgments");
   check(bool(worker.storage_frontier().checkpoint) == publishing,
    "terminal close preserves only actually published checkpoints");
  }
  bool restored = false;
  Worker recovered(io, configuration(), capacity, limits(), compact);
  recovered.recover([&](auto &reader) {
   std::array<char, 5> bytes{};
   check(reader.descriptor().length == bytes.size() && reader.read_at(0, bytes) == bytes.size() &&
    std::string_view(bytes.data(), bytes.size()) == "image", "terminal publication recovers exact application bytes");
   restored = true;
  });
  check(restored == publishing && !recovered.fenced(), "terminal preparation and publication reopen at their actual durable boundaries");
  recovered.close(); for (unsigned turn = 0; turn < 1000 && !recovered.drained(); ++turn) { recovered.run_one({0, 100}); }
  check(recovered.drained(), "recovered terminal fixture retires all retained history");
 }
}

void terminal_output_and_dispatch_failure() {
 for (bool dispatch_failure : {false, true}) {
  auto directory = std::filesystem::current_path() / ".scratch" /
   ("worker-terminal-output-" + std::to_string(dispatch_failure) + "-" + std::to_string(::getpid()));
  std::filesystem::create_directories(directory); ::chmod(directory.c_str(), 0700);
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{directory};
  auto io = std::make_shared<kronuz::journal::PosixIO>(directory, full_flush);
  Worker worker(io, configuration(), admission(), limits(), compact, {16,128,true});
  Identity id{}; id[0]='F'; worker.create(id);
  for (unsigned turn=0; turn<100 && !worker.ready(); ++turn) {
   worker.run_one({100,100});
   if (auto job=worker.take_io_operation()) {
    if (dispatch_failure) {
     auto original=job;
     worker.close(); worker.storage_operation_failed(job,"injected unsubmitted dispatch failure");
     check(worker.fenced() && !original->done() && !original->in_flight() && !worker.owns_io_operation(original),
      "unsubmitted driver failure abandons locally without fabricating operation completion");
     break;
    }
    kronuz::journal::drive_synchronously(*job);
   }
  }
  if (!dispatch_failure) {
   worker.try_submit(Start{}); worker.try_submit(Tick{100,100});
   for (unsigned turn=0; turn<100; ++turn) {
    auto result=worker.run_one({100,100});
    if (auto original=worker.take_io_operation()) { kronuz::journal::drive_synchronously(*original); }
    if (result==TurnResult::Blocked) { break; }
   }
   auto applied=worker.applied_index(); worker.close();
   check(worker.take_actions().empty(), "terminal output remains owned instead of releasing retained protocol effects");
   worker.applied({1}); worker.application_failed(1,"late application failure");
   check(worker.applied_index()==applied && !worker.fenced(), "late application callbacks cannot restart or fence unrelated terminal work");
  }
  for(unsigned turn=0;turn<1000 && !worker.drained();++turn) {
   worker.run_one({100,100});
   if(auto original=worker.take_io_operation()) { kronuz::journal::drive_synchronously(*original); }
   check(worker.take_actions().empty(), "closed worker never hands protocol work to the host during retirement");
  }
  check(worker.drained(), "terminal output and dispatch-failure ownership drain without an actor waiting forever");
 }
}

void completion_appends() {
	for (bool fail : {false, true}) {
		auto directory = std::filesystem::current_path() / ".scratch" / ("worker-completion-" + std::to_string(fail) + "-" + std::to_string(::getpid()));
		std::filesystem::create_directories(directory); ::chmod(directory.c_str(), 0700);
		struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{directory};
		auto io = std::make_shared<kronuz::journal::PosixIO>(directory, full_flush);
		check(throws([&] { Worker rejected(*io, configuration(), admission(), limits(), compact, {16, 128, true}); }), "asynchronous worker rejects borrowed backend before IO");
		Worker worker(io, configuration(), admission(), limits(), compact, {16, 128, true});
		kronuz::journal::Identity identity{}; identity[0] = 'A'; worker.create(identity);
		for (unsigned turn = 0; turn < 10; ++turn) {
			// Bootstrap inventory is bounded; claim only after initialization is queued.
			if (worker.run_one({100, 100}) == TurnResult::IOPending) { break; }
		}
		auto job = worker.take_io_operation();
		check(job && !worker.ready() && !worker.take_io_operation(), "initialization job has one external owner claim and gates readiness");
		if (!job) { return; }
		auto frontier = worker.storage_frontier(); auto outstanding = worker.accounting()->outstanding;
		job->submitted(); auto completion = kronuz::journal::detail::execute_primitive(job->io(), job->request());
		check(worker.run_one({1000, 100}) == TurnResult::IOPending && worker.storage_frontier().sequence == frontier.sequence && worker.accounting()->outstanding == outstanding, "held initialization primitive retains frontier and admission");
		if (fail) {
			worker.storage_operation_failed(job, "injected driver failure after submission");
			check(worker.fenced() && job->in_flight() && worker.accounting()->tainted, "driver failure fences without fabricating completion or refund");
			check(job->complete(std::move(completion)) && job->done(), "original submitted primitive is reaped after worker fencing");
			continue;
		}
		check(job->complete(std::move(completion)), "owner accepts original initialization completion");
		kronuz::journal::drive_synchronously(*job);
		check(!worker.ready() && worker.run_one({1000, 100}) == TurnResult::Stored && worker.ready(), "readiness follows final barrier and owner settlement");
		worker.storage_operation_failed(job, "stale driver failure");
		check(!worker.fenced(), "retired operation cannot fence current worker");
		worker.try_submit(Start{}); worker.try_submit(Tick{1000, 100});
		unsigned durable_jobs = 0; bool proposed = false; std::vector<std::string> commands;
		for (unsigned turn = 0; turn < 200 && commands.empty(); ++turn) {
			auto result = worker.run_one({1000 + turn, 100});
			if (result == TurnResult::IOPending) {
				auto next = worker.take_io_operation();
				check(next && !worker.take_io_operation(), "each consensus append is dispatched exactly once");
				if (!next) { break; }
				auto committed = worker.committed();
				next->submitted(); auto held = kronuz::journal::detail::execute_primitive(next->io(), next->request());
				check(worker.run_one({2000 + turn, 100}) == TurnResult::IOPending && worker.committed() == committed, "pending consensus IO advances clock without releasing commit");
				check(next->complete(std::move(held)), "matching consensus primitive completes");
				kronuz::journal::drive_synchronously(*next); ++durable_jobs;
			}
			for (const auto& action : worker.take_actions()) {
				check(!std::holds_alternative<Persist>(action), "completion worker retains persistence internally");
				if (auto batch = std::get_if<Committed>(&action)) {
					for (const auto& entry : batch->entries) { if (entry.kind == EntryKind::Command) { commands.push_back(entry.payload); } }
					worker.applied({batch->entries.back().index});
				}
			}
			if (!proposed && worker.role() == Role::Leader) {
				proposed = worker.try_submit(Propose{11, "completion-command"}) == SubmitResult::Accepted;
			}
		}
		// The ballot, the lazy NoOp with the command, and the commit (docs/mechanisms/lazy-noop.md).
		check(proposed && durable_jobs >= 3 && commands == std::vector<std::string>{"completion-command"} && !worker.fenced(), "election and command application require their complete durable append chain");
	}
}
void completion_storage() {
	for (int cancel_at : {-1, 0, 1, 2}) {
		auto directory = std::filesystem::current_path() / ".scratch" / ("worker-all-io-" + std::to_string(cancel_at) + "-" + std::to_string(::getpid()));
		std::filesystem::create_directories(directory); ::chmod(directory.c_str(), 0700);
		struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{directory};
		auto io = std::make_shared<kronuz::journal::PosixIO>(directory, full_flush);
		Worker worker(io, configuration(), {{256 * 1024, 512}, {16 * 1024, 3}, {64 * 1024, 4}, 8, 3}, limits(), compact, {16, 128, false, true});
		kronuz::journal::Identity identity{}; identity[0] = 'Q'; worker.create(identity);
		auto pump = [&] {
			worker.run_one({100, 100});
			if (auto job = worker.take_io_operation()) { kronuz::journal::drive_synchronously(*job); }
			for (auto& action : worker.take_actions()) { if (auto batch = std::get_if<Committed>(&action)) { worker.applied({batch->entries.back().index}); } }
		};
		for (unsigned turn = 0; turn < 500 && !worker.ready(); ++turn) { pump(); }
		check(worker.ready(), "full completion profile initializes through owned IO");
		worker.try_submit(Start{}); worker.try_submit(Tick{100, 100});
		bool asked = false;
		for (unsigned turn = 0; turn < 500 && worker.applied_index() < 1; ++turn) { request_noop(worker, asked); pump(); }
		check(worker.role() == Role::Leader && worker.applied_index() == 1, "full completion profile elects and applies its durable barrier");
		auto id = worker.reserve_checkpoint(16); check(bool(id), "full completion checkpoint reserves capacity"); if (!id) { continue; }
		worker.attach_capture(*id, {70, 1, worker.term()}); worker.offer_application_chunk(*id, "image", true);
		int artifact_jobs = 0; bool canceled = false; unsigned published = 0;
		for (unsigned turn = 0; turn < 500 && worker.checkpoint_active(*id); ++turn) {
			worker.run_one({100, 100});
			if (auto job = worker.take_io_operation()) {
				bool target = std::dynamic_pointer_cast<kronuz::journal::StoreArtifactOperation>(job) && artifact_jobs++ == cancel_at;
				if (target) {
					job->submitted(); auto held = kronuz::journal::detail::execute_primitive(job->io(), job->request()); auto outstanding = worker.accounting()->outstanding;
					check(worker.cancel_checkpoint(*id) == CancelResult::Pending && worker.cancel_checkpoint(*id) == CancelResult::Pending, "accepted checkpoint quantum latches idempotent pending cancellation");
					check(worker.checkpoint_active(*id) && worker.accounting()->outstanding == outstanding && !worker.reserve_checkpoint(16), "pending cancellation retains capacity and denies replacement reuse");
					check(worker.run_one({1000, 100}) == TurnResult::IOPending && !worker.fenced(), "canceling accepted disk IO preserves protocol clock without fencing");
					check(job->complete(std::move(held)), "pending cancellation reaps the original completion"); canceled = true;
				}
				kronuz::journal::drive_synchronously(*job);
			}
			for (auto& action : worker.take_actions()) { published += std::holds_alternative<CheckpointPublished>(action); }
		}
		for (unsigned turn = 0; turn < 100 && !canceled && !published; ++turn) { worker.run_one({100, 100}); if (auto job = worker.take_io_operation()) { kronuz::journal::drive_synchronously(*job); } for (auto& action : worker.take_actions()) { published += std::holds_alternative<CheckpointPublished>(action); } }
		check(!worker.fenced() && !worker.checkpoint_active(*id) && worker.cancel_checkpoint(*id) == CancelResult::Stale, "settled full completion checkpoint disposes its identity exactly once");
		check(cancel_at < 0 ? published == 1 && worker.base_index() == 1 : canceled && published == 0 && worker.base_index() == 0, "full completion publication or cancellation preserves its exact Core boundary");
	}
}
void retired_completion_worker() {
	auto directory = std::filesystem::current_path() / ".scratch" / ("worker-retired-completion-" + std::to_string(::getpid()));
	std::filesystem::create_directories(directory); ::chmod(directory.c_str(), 0700);
	struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{directory};
	auto io = std::make_shared<kronuz::journal::PosixIO>(directory, full_flush);
	auto worker = std::make_unique<Worker>(io, configuration(), admission(), limits(), compact, WorkerLimits{16, 128, true});
	kronuz::journal::Identity identity{}; identity[0] = 'R'; worker->create(identity);
	for (unsigned turn = 0; turn < 10; ++turn) { if (worker->run_one({100, 100}) == TurnResult::IOPending) { break; } }
	auto operation = worker->take_io_operation(); check(bool(operation), "retired worker hands initialization to its driver");
	if (!operation) { return; }
	operation->submitted(); auto original = kronuz::journal::detail::execute_primitive(operation->io(), operation->request());
	worker.reset(); io.reset();
	check(operation->complete(std::move(original)), "accepted original completion survives Worker and backend facade retirement");
	kronuz::journal::drive_synchronously(*operation); operation.reset();
	kronuz::journal::PosixIO reopened(directory, full_flush); Worker recovered(reopened, configuration(), admission(), limits(), compact);
	recovered.recover([](auto&) { throw std::runtime_error("unexpected retired checkpoint"); });
	for (unsigned turn = 0; turn < 10 && !recovered.ready(); ++turn) { recovered.run_one({100, 100}); }
	check(recovered.ready() && !recovered.fenced(), "retired Worker operation completes typed durable initialization and releases lock");
}

void completion_channel_cancellation() {
	SnapshotFixture fixture("completion-channel-cancel", SnapshotLimits{7, 100000}, SnapshotFixture::quota(), true, true);
	auto& worker = fixture.worker; SnapshotChannel channel(worker);
	Identity local{}, remote{}; local[0] = 'l'; remote[0] = 'r'; TrustedSession session{2, local, remote}; channel.register_session(session);
	auto fixed = worker.configuration(); TransferEnvelope envelope{fixed.cluster, fixed.configuration, remote, local, 2, 1, {1, 17, {1, 1}}};
	auto begin = encode_transfer(TransferKind::Begin, envelope, encode_snapshot(fixture.context("data").descriptor, *worker.snapshot_policy()));
	channel.receive(session, std::span<const char>(begin.data(), begin.size())); auto id = channel.incoming_snapshot();
	check(bool(id), "completion channel owns incoming Begin"); if (!id) { return; }
	std::shared_ptr<kronuz::journal::IOOperation> pending;
	for (unsigned turn = 0; turn < 100 && !pending; ++turn) {
		worker.run_one({0, 100});
		if (auto job = worker.take_io_operation()) { if (std::dynamic_pointer_cast<kronuz::journal::StoreArtifactOperation>(job)) { pending = job; } else { kronuz::journal::drive_synchronously(*job); } }
		fixture.drain();
	}
	check(bool(pending), "completion channel reaches owned application creation"); if (!pending) { return; }
	pending->submitted(); auto original = kronuz::journal::detail::execute_primitive(pending->io(), pending->request());
	auto accepted = channel.outbound(); check(bool(accepted), "cancel fixture retains Accepted output pressure"); auto output_token = accepted->token;
	auto cancel = encode_transfer(TransferKind::Cancel, envelope, {}); channel.receive(session, std::span<const char>(cancel.data(), cancel.size()));
	check(worker.snapshot_canceling(*id) && !channel.drained() && !worker.pending_snapshot_result(), "channel retains pending receiver before original completion");
	auto repeated = channel.receive(session, std::span<const char>(begin.data(), begin.size()));
	check(repeated.result == TransferReceive::Accepted && repeated.consumed == begin.size() && channel.outbound()->token == output_token, "canceling duplicate Begin creates no new acceptance under output pressure");
	auto chunk = encode_transfer(TransferKind::Chunk, envelope, transfer_chunk_body(90, 0, "data", true));
	auto discarded = channel.receive(session, std::span<const char>(chunk.data(), chunk.size()));
	check(discarded.result == TransferReceive::Accepted && discarded.consumed == chunk.size() && channel.outbound()->token == output_token, "canceling receiver consumes already-sent data without credit or mailbox reuse");
	worker.run_one({1000, 100}); channel.run_one({1000, 100}); worker.take_actions();  // the expired timer sends pre-votes (D7)
	worker.try_submit(Receive{2, PreVoteResponse{worker.term(), worker.term() + 1, true}});
	check(worker.run_one({1000, 100}) == TurnResult::IOPending && worker.busy(), "held maintenance IO permits a fully funded election persistence request");
	channel.session_closed(session); check(!channel.drained(), "disconnect retains canceling receiver through original IO");
	check(pending->complete(std::move(original)), "disconnected receiver reaps original accepted creation"); kronuz::journal::drive_synchronously(*pending);
	worker.run_one({1000, 100}); channel.run_one({1000, 100});
	check(channel.drained() && !worker.pending_snapshot_result() && !worker.fenced(), "disconnected cancellation drains exact terminal result after accounting settles");
	check(worker.run_one({1000, 100}) == TurnResult::IOPending, "funded Raft append precedes the next maintenance quantum");
	auto append = worker.take_io_operation(); check(bool(std::dynamic_pointer_cast<kronuz::journal::StoreAppend>(append)), "maintenance reaping resumes its pre-funded consensus append"); if (append) { kronuz::journal::drive_synchronously(*append); worker.run_one({1000, 100}); }
}
void terminal_reclamation_original() {
	SnapshotFixture fixture("terminal-reclaim", SnapshotLimits{7, 100000}, SnapshotFixture::quota(), true, true);
	auto& worker = fixture.worker;
	bool held = false;
	for (unsigned turn = 0; turn < 10000 && !held; ++turn) {
		worker.try_submit(Read{turn + 1});
		worker.run_one({0, 100});
		if (auto job = worker.take_io_operation()) {
			if (!std::dynamic_pointer_cast<kronuz::journal::StoreReclaim>(job)) { kronuz::journal::drive_synchronously(*job); }
			else {
				job->submitted(); auto outcome = kronuz::journal::detail::execute_primitive(job->io(), job->request());
				auto debt = worker.accounting()->outstanding;
				worker.close();
				for (unsigned wait = 0; wait < 20; ++wait) {
					worker.run_one({0, 100});
					check(!worker.drained() && !job->done() && worker.owns_io_operation(job) && worker.accounting()->outstanding == debt,
						"terminal reclamation retains its accepted original and quota");
				}
				check(job->complete(std::move(outcome)), "terminal reclamation observes its authentic completion");
				kronuz::journal::drive_synchronously(*job);
				for (unsigned wait = 0; wait < 10000 && !worker.drained(); ++wait) { worker.run_one({0, 100}); }
				check(worker.drained() && !worker.fenced(), "terminal reclamation settles before bounded protocol retirement");
				held = true;
			}
		}
		fixture.drain();
	}
	check(held, "terminal regression reaches an accepted reclamation original");
}
void terminal_snapshot_readback() {
	for (unsigned kind : {0u, 1u}) {
		SnapshotFixture fixture("terminal-readback-" + std::to_string(kind), SnapshotLimits{7, 100000}, SnapshotFixture::quota(), true, true);
		auto& worker = fixture.worker;
		std::string payload(65553, 't');
		auto id = worker.reserve_snapshot(fixture.context(payload));
		check(bool(id), "terminal verification reserves incoming snapshot");
		if (!id) { continue; }
		fixture.send(*id, payload);
		bool held = false;
		for (unsigned turn = 0; turn < 10000 && !held; ++turn) {
			worker.run_one({0, 100});
			if (auto job = worker.take_io_operation()) {
				bool target = kind == 0 ? bool(std::dynamic_pointer_cast<kronuz::journal::ArtifactOpen>(job)) : bool(std::dynamic_pointer_cast<kronuz::journal::ArtifactRead>(job));
				if (!target) { kronuz::journal::drive_synchronously(*job); }
				else {
					job->submitted(); auto outcome = kronuz::journal::detail::execute_primitive(job->io(), job->request());
					auto debt = worker.accounting()->outstanding;
					worker.close();
					for (unsigned wait = 0; wait < 20; ++wait) {
						worker.run_one({0, 100});
						check(!worker.drained() && !job->done() && worker.accounting()->outstanding == debt && !worker.validation_chunk(), "terminal verification retains original completion and admission debt");
					}
					check(job->complete(std::move(outcome)), "terminal verification reaps its authentic accepted completion");
					kronuz::journal::drive_synchronously(*job);
					for (unsigned wait = 0; wait < 10000 && !worker.drained(); ++wait) { worker.run_one({0, 100}); }
					check(worker.drained() && !worker.fenced() && !worker.snapshot_activation() && worker.take_actions().empty(), "terminal verification drains without install or synthesized acknowledgement");
					held = true;
				}
			}
		}
		check(held, "terminal verification reaches the requested original operation");
	}
}
void completion_snapshot_readback() {
	for (int cancel_kind : {-1, 0, 1}) {
		SnapshotFixture fixture("completion-read-" + std::to_string(cancel_kind), SnapshotLimits{7, 100000}, SnapshotFixture::quota(), true, true);
		auto& worker = fixture.worker; fixture.io.artifact_read_chunk = 1023;
		std::string payload(65553, 'r'); auto id = worker.reserve_snapshot(fixture.context(payload)); check(bool(id), "completion snapshot reserves incoming state"); if (!id) { continue; } fixture.send(*id, payload);
		std::string candidate; bool canceled = false; Token eof = 0;
		for (unsigned turn = 0; turn < 10000 && !canceled && !eof && !worker.fenced(); ++turn) {
			worker.run_one({0, 100});
			if (auto job = worker.take_io_operation()) {
				bool target = cancel_kind == 0 ? bool(std::dynamic_pointer_cast<kronuz::journal::ArtifactOpen>(job)) : cancel_kind == 1 && bool(std::dynamic_pointer_cast<kronuz::journal::ArtifactRead>(job));
				if (target) {
					job->submitted(); auto held = kronuz::journal::detail::execute_primitive(job->io(), job->request()); auto outstanding = worker.accounting()->outstanding;
					check(worker.cancel_snapshot(*id) == CancelResult::Pending && worker.cancel_snapshot(*id) == CancelResult::Pending, "accepted verification IO latches one cancellation reason");
					check(!worker.pending_snapshot_result() && !worker.validation_chunk() && !worker.snapshot_validated(*id) && worker.request_install(*id) == SubmitResult::Busy && worker.accounting()->outstanding == outstanding, "canceling verification exposes no terminal result, validation or admission refund");
					check(worker.run_one({1000, 100}) == TurnResult::IOPending && !worker.fenced(), "incoming cancellation waits for original reaping without blocking clock progress");
					check(job->complete(std::move(held)), "original verification completion survives cancellation"); kronuz::journal::drive_synchronously(*job); worker.run_one({1000, 100});
					auto result = worker.take_snapshot_result(); check(result && result->reason == SnapshotReason::Canceled && !worker.take_snapshot_result() && worker.cancel_snapshot(*id) == CancelResult::Stale, "verification settlement emits one cancellation result"); canceled = true;
				} else { kronuz::journal::drive_synchronously(*job); }
			}
			fixture.drain();
			if (auto view = worker.validation_chunk()) { if (view->verified_eof) { eof = view->chunk; } else { candidate.append(view->bytes.data(), view->bytes.size()); } check(worker.consume_validation(*id, view->chunk) == ValidationAck::Accepted, "completion readback consumes exact owned validation views"); }
		}
		check(!worker.fenced() && (cancel_kind < 0 ? eof && candidate == payload : canceled), "partial completion reads verify exact payload or dispose cancellation safely");
		if (eof) { check(worker.validation_succeeded(*id, eof) == ValidationAck::Accepted && worker.snapshot_validated(*id), "completion readback reaches semantically validated EOF"); worker.cancel_snapshot(*id); worker.take_snapshot_result(); }
	}
}

void terminal_published_activation() {
	SnapshotFixture fixture("terminal-published-activation", SnapshotLimits{7, 100000}, SnapshotFixture::quota(), true, true);
	auto& worker = fixture.worker;
	auto id = worker.reserve_snapshot(fixture.context("image"));
	check(bool(id), "terminal activation reserves incoming image");
	if (!id) { return; }
	validate_incoming(fixture, *id, "image");
	check(worker.request_install(*id) == SubmitResult::Accepted, "terminal activation admits validated image");
	for (unsigned turn = 0; turn < 1000 && !worker.snapshot_activation(); ++turn) { fixture.pump(); }
	auto activation = worker.snapshot_activation();
	check(bool(activation) && bool(worker.storage_frontier().checkpoint), "terminal activation waits after actual manifest publication");
	if (!activation) { return; }
	worker.close();
	check(worker.snapshot_activated(*id, activation->token) == ValidationAck::NotReady &&
		worker.snapshot_activation_failed(*id, activation->token) == ValidationAck::NotReady,
		"terminal activation ignores delayed success and failure consumers");
	for (unsigned turn = 0; turn < 10000 && !worker.drained(); ++turn) { worker.run_one({0, 100}); }
	check(worker.drained() && !worker.fenced() && !worker.accounting()->tainted && worker.take_actions().empty(),
		"published terminal image drains without fabricated activation or storage taint");
}
