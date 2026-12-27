// Worker's turns: the real Worker, packs, failures, initialization, follower batching, API guards, the receiving protocol and records
#include "worker_test_support.h"

using namespace worker_test_detail;

void real_worker() {
	auto directory = std::filesystem::current_path() / ".scratch" / ("consensus-worker-" + std::to_string(::getpid()));
	std::filesystem::create_directories(directory); ::chmod(directory.c_str(), 0700);
	struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{directory};
	std::vector<std::string> commands;
	{
		kronuz::journal::PosixIO io(directory, full_flush); Worker worker(io, configuration(), admission(), limits(), compact, {2, 1});
		kronuz::journal::Identity identity{}; identity[0] = 'W'; worker.create(identity);
		for (unsigned turn = 0; turn < 10 && !worker.ready(); ++turn) { worker.run_one({100, 100}); }
		check(worker.ready(), "worker completes bounded bootstrap inventory and initialization");
		check(worker.try_submit(Start{}) == SubmitResult::Accepted, "worker starts protocol after durable initialization");
		check(worker.try_submit(Tick{100, 100}) == SubmitResult::Accepted, "worker preowns complete election pack");
		bool blocked = false;
		for (unsigned turn = 0; turn < 10 && !blocked; ++turn) { blocked = worker.run_one({100, 100}) == TurnResult::Blocked; }
		check(blocked && worker.committed() == 0 && !worker.fenced(), "output pressure retains the next durable election completion");
		check(worker.try_submit(Read{99}) == SubmitResult::Busy, "undrained output blocks external protocol admission");
		Event retained_busy = Propose{99, std::string(512, 'b')};
		auto busy_data = std::get<Propose>(retained_busy).command.data();
		check(worker.try_submit_retained(retained_busy) == SubmitResult::Busy &&
			std::get<Propose>(retained_busy).command.data() == busy_data &&
			std::get<Propose>(retained_busy).command == std::string(512, 'b'),
			"Busy retained admission leaves the caller event and allocation intact");
		if (admission_benchmark) {
			constexpr unsigned iterations = 100000;
			std::cout << "profile,payload_bytes,attempts,cpu_seconds\n";
			for (unsigned sample = 0; sample != 6; ++sample) {
				const bool retained = (sample % 2) != 0;
				bool busy = true;
				const auto start = std::clock();
				for (unsigned attempt = 0; attempt != iterations; ++attempt) {
					const auto result = retained ? worker.try_submit_retained(retained_busy) : worker.try_submit(retained_busy);
					busy = busy && result == SubmitResult::Busy;
				}
				const auto elapsed = double(std::clock() - start) / CLOCKS_PER_SEC;
				check(busy, "paired admission benchmark preserves Busy state");
				std::cout << (retained ? "retained" : "by_value") << ",512," << iterations << ',' << elapsed << '\n';
			}
		}
		unsigned maintenance = 0;
		bool hold_noop = true;
		auto drain = [&] {
			for (const auto& action : worker.take_actions()) {
				check(!std::holds_alternative<Persist>(action), "internal persistence never escapes worker");
				if (auto batch = std::get_if<Committed>(&action)) {
					for (const auto& entry : batch->entries) { if (entry.kind == EntryKind::Command) { commands.push_back(entry.payload); } }
					if (hold_noop && batch->entries.back().index == 1) { hold_noop = false; }
					else { worker.applied({batch->entries.back().index}); }
				}
			}
		};
		bool asked = false;
		for (unsigned turn = 0; turn < 100 && worker.committed() < 1; ++turn) {
			request_noop(worker, asked);
			if (worker.run_one({100, 100}) == TurnResult::Maintenance) { ++maintenance; } drain();
		}
		check(worker.role() == Role::Leader && worker.committed() == 1 && worker.applied_index() == 0 && !worker.fenced(), "the election and the requested NoOp complete through real durable storage");
		// Drain due maintenance before exercising denied pre-event admission.
		while (worker.try_submit(Read{1}) == SubmitResult::Busy) { worker.run_one({100, 100}); drain(); }
		drain();
		auto before = worker.accounting()->used;
		auto proposal = worker.try_submit(Propose{2, std::string(1024, 'x')});
		for (unsigned turn = 0; turn < 10 && proposal == SubmitResult::Busy; ++turn) {  // a maintenance turn falls due
			worker.run_one({100, 100}); drain(); before = worker.accounting()->used;
			proposal = worker.try_submit(Propose{2, std::string(1024, 'x')});
		}
		check(proposal == SubmitResult::Pressure && worker.term() == 1 && worker.committed() == 1 && worker.accounting()->used == before, "denied pre-event reservation leaves durable and Core state unchanged");
		Event retained_pressure = Propose{2, std::string(1024, 'p')};
		auto pressure_data = std::get<Propose>(retained_pressure).command.data();
		check(worker.try_submit_retained(retained_pressure) == SubmitResult::Pressure &&
			std::get<Propose>(retained_pressure).command.data() == pressure_data &&
			std::get<Propose>(retained_pressure).command == std::string(1024, 'p') && worker.accounting()->used == before,
			"Pressure retained admission preserves event bytes and refunds partial reservations");
		Event retained_accepted = Propose{3, "state"};
		check(worker.try_submit_retained(retained_accepted) == SubmitResult::Accepted, "small retained event transfers its commit continuation");
		worker.applied({1});
		check(worker.applied_index() == 1, "application completion survives busy command persistence");
		for (unsigned turn = 0; turn < 100 && worker.applied_index() < 2; ++turn) { worker.run_one({100, 100}); drain(); }
		check(commands == std::vector<std::string>{"state"} && worker.applied_index() == 2 && !worker.fenced(), "worker reliably delivers and applies a committed command");
		check(maintenance > 0, "mandatory reclamation runs during election foreground traffic");
		unsigned accepted = 0, slices = 0;
		for (unsigned turn = 0; turn < 100 && accepted < 32; ++turn) {
			auto result = worker.try_submit(Read{100 + accepted});
			if (result == SubmitResult::Accepted) { ++accepted; drain(); }
			else if (worker.run_one({100, 100}) == TurnResult::Maintenance) { ++slices; }
		}
		check(accepted == 32 && slices >= 15, "continuous foreground reads cannot bypass mandatory bounded reclamation turns");
	}
	{
		kronuz::journal::PosixIO io(directory, full_flush); Worker worker(io, configuration(), admission(), limits(), compact, {2, 1});
		worker.recover([](auto&) { throw std::runtime_error("unexpected checkpoint"); });
		for (unsigned turn = 0; turn < 10 && !worker.ready(); ++turn) { worker.run_one({100, 100}); }
		check(worker.ready() && worker.committed() == 2, "worker owns typed recovery before protocol admission");
		worker.try_submit(Start{}); auto actions = worker.take_actions();
		bool restored = false;
		for (const auto& action : actions) { if (auto batch = std::get_if<Committed>(&action)) { restored = batch->entries.back().payload == "state"; } }
		check(restored, "restarted worker replays exact durable committed command");
	}
}
void partial_control_pack() {
	auto directory = std::filesystem::current_path() / ".scratch" / ("worker-control-" + std::to_string(::getpid()));
	std::filesystem::create_directories(directory); ::chmod(directory.c_str(), 0700);
	struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{directory};
	// The least that funds the election: the new journal's 168 bytes and the continuation pack (183,
	// journal:bef285c), the control pool the pack exactly.
	const auto pack = Worker::continuation_pack(limits(), {}).logical_bytes;
	kronuz::journal::AdmissionLimits scarce{{168 + pack, 100}, {pack, 3}, {0, 0}, 5, 3};
	{
		kronuz::journal::PosixIO io(directory, full_flush); Worker worker(io, configuration(), scarce, limits(), compact);
		kronuz::journal::Identity identity{}; identity[0] = 'P'; worker.create(identity);
		while (!worker.ready()) { worker.run_one({100, 100}); }
		worker.try_submit(Start{}); worker.try_submit(Tick{100, 100});
		for (unsigned turn = 0; turn < 30 && worker.committed() < 1; ++turn) { worker.run_one({100, 100}); worker.take_actions(); }
		check(worker.role() == Role::Leader && worker.accounting()->control_available.logical_bytes < pack, "election consumes protection when no unprotected bytes remain");
		auto used = worker.accounting()->used;
		check(worker.try_submit(Tick{100, 100}) == SubmitResult::Accepted && worker.accounting()->used == used, "leader tick needs no campaign pack or storage growth under pressure");
	}
	{
		kronuz::journal::PosixIO io(directory, full_flush); Worker worker(io, configuration(), scarce, limits(), compact);
		worker.recover([](auto&) {}); while (!worker.ready()) { worker.run_one({100, 100}); }
		worker.try_submit(Start{}); worker.take_actions(); auto used = worker.accounting()->used;
		check(worker.try_submit(Tick{100, 100}) == SubmitResult::Pressure && worker.term() == 1, "partial campaign pack denial leaves recovered follower term unchanged");
		check(worker.accounting()->tickets == 0 && worker.accounting()->outstanding == kronuz::journal::StorageResources{} && worker.accounting()->used == used, "partial pack acquisition refunds every pre-IO reservation");
	}
}
void failures_and_multi_action_output() {
	for (bool inject : {false, true}) {
		auto directory = std::filesystem::current_path() / ".scratch" / ((inject ? "worker-failure-" : "worker-output-") + std::to_string(::getpid()));
		std::filesystem::create_directories(directory); ::chmod(directory.c_str(), 0700);
		struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{directory};
		FaultIO io(directory); auto fixed = configuration(); if (!inject) { fixed.voters = {1, 2, 3}; }
		Worker worker(io, fixed, admission(), limits(), compact); kronuz::journal::Identity identity{}; identity[0] = 'F';
		worker.create(identity); while (!worker.ready()) { worker.run_one({100, 100}); }
		worker.try_submit(Start{}); worker.try_submit(Tick{100, 100});
		if (fixed.voters.size() > 1) {  // pre-vote (Track C, D7): one peer's grant starts the campaign
			worker.take_actions();
			worker.try_submit(Receive{2, PreVoteResponse{worker.term(), worker.term() + 1, true}});
		}
		check(worker.run_one({100, 100}) == TurnResult::Stored && worker.run_one({100, 100}) == TurnResult::Completed, "worker establishes candidate output through matching durable completion");
		if (inject) {
			// A lone voter elects itself lazily (docs/mechanisms/lazy-noop.md): a change on it answers
			// NotReady at once, occupying output, and appends the NoOp, whose sync fails.
			worker.take_actions();
			Membership next = *worker.membership(); next.members.push_back({2, next.next_incarnation, MemberRole::Learner}); ++next.next_incarnation;
			check(worker.try_submit(ChangeMembership{7, next}) == SubmitResult::Accepted, "a change on the lazy leader is admitted");
			io.fail_sync = true;
			check(worker.run_one({100, 100}) == TurnResult::Fenced && worker.role() == Role::Fenced && !worker.ready(), "storage failure fences Core and Store while output is occupied");
			auto retained = worker.take_actions(); auto terminal = worker.take_actions();
			check(retained.size() == 1 && std::holds_alternative<Reject>(retained[0]) && terminal.size() == 1 && std::holds_alternative<Fenced>(terminal[0]), "terminal notice survives behind retained output without overwrite");
			check(worker.take_actions().empty() && worker.accounting()->tainted, "terminal notice drains exactly once and uncertain accounting stays fenced");
		} else {
			check(worker.try_submit(Read{1}) == SubmitResult::Busy && worker.run_one({100, 100}) == TurnResult::Blocked, "multi-action output blocks protocol steps under pressure");
			auto actions = worker.take_actions(); std::size_t sends = 0, changes = 0;
			for (const auto& action : actions) { sends += std::holds_alternative<Send>(action); changes += std::holds_alternative<RoleChanged>(action); }
			check(actions.size() == 3 && sends == 2 && changes == 1 && !worker.fenced(), "one output batch retains role change and every voter request");
		}
	}
}
void interrupted_initialization() {
	auto directory = std::filesystem::current_path() / ".scratch" / ("worker-bootstrap-" + std::to_string(::getpid()));
	std::filesystem::create_directories(directory); ::chmod(directory.c_str(), 0700);
	struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{directory};
	{
		kronuz::journal::PosixIO io(directory, full_flush); Worker worker(io, configuration(), admission(), limits(), compact);
		kronuz::journal::Identity identity{}; identity[0] = 'B'; worker.create(identity);
		check(!worker.ready(), "create can return before queued typed initialization is durable");
	}
	{
		kronuz::journal::PosixIO io(directory, full_flush); Worker worker(io, configuration(), admission(), limits(), compact);
		worker.recover([](auto&) {});
		for (unsigned turn = 0; turn < 10 && !worker.ready(); ++turn) { worker.run_one({100, 100}); }
		check(worker.ready() && worker.try_submit(Start{}) == SubmitResult::Accepted, "verified empty bootstrap resumes typed initialization after restart");
		worker.try_submit(Tick{100, 100});
		Index delivered = 0; bool asked = false;
		for (unsigned turn = 0; turn < 30 && !delivered; ++turn) {
			request_noop(worker, asked);
			worker.run_one({100, 100});
			for (const auto& action : worker.take_actions()) { if (auto batch = std::get_if<Committed>(&action)) { delivered = batch->entries.back().index; } }
		}
		worker.application_failed(99, "stale"); check(!worker.fenced(), "stale application failures do not fence another delivery");
		check(worker.try_submit(Propose{1, "pending"}) == SubmitResult::Accepted, "later persistence may overlap earlier application delivery");
		worker.application_failed(delivered, "injected application failure");
		check(worker.fenced() && worker.role() == Role::Fenced && worker.accounting()->tainted, "matching application failure fences Core and Store during persistence");
		check(worker.take_actions().size() == 1 && worker.take_actions().empty(), "application failure retains one terminal notice");
	}
}

// Track C, D15: appends a follower receives while a batch persists are held and stepped as
// one Receive, so they take one storage append; every RPC is still answered.
std::pair<std::uint64_t, std::set<Token>> follower_appends(std::size_t batch_bytes) {
	SnapshotFixture::Directory directory("follower-batch-" + std::to_string(batch_bytes));
	auto io = std::make_shared<FaultIO>(directory.path);
	WorkerLimits scheduling{4, 1, false, false};
	scheduling.follower_batch_bytes = batch_bytes;
	scheduling.follower_batch_entries = batch_bytes ? 64 : 0;
	Worker worker(io, SnapshotFixture::fixed(), SnapshotFixture::quota(), limits(), compact, scheduling);
	kronuz::journal::Identity identity{}; identity[0] = 'B'; worker.create(identity);
	for (unsigned turn = 0; turn < 100 && !worker.ready(); ++turn) { worker.run_one({0, 100}); if (auto job = worker.take_io_operation()) { kronuz::journal::drive_synchronously(*job); } }
	worker.try_submit(Start{});
	std::set<Token> answered;
	auto drain = [&] {
		for (const auto& action : worker.take_actions()) {
			if (auto send = std::get_if<Send>(&action)) {
				if (auto r = std::get_if<AppendResponse>(&send->message); r && r->success) { answered.insert(r->rpc); }
			}
			if (auto range = std::get_if<Committed>(&action)) { worker.applied({range->entries.back().index}); }
		}
	};
	drain();
	Receive a{2, AppendRequest{1, 41, 0, 0, 0, 0, {{1, 1, EntryKind::Command, "a"}}}};
	Receive b{2, AppendRequest{1, 42, 1, 1, 0, 0, {{2, 1, EntryKind::Command, "b"}}}};
	Receive c{2, AppendRequest{1, 43, 2, 1, 0, 0, {{3, 1, EntryKind::Command, "c"}}}};
	const auto before = worker.storage_frontier().sequence;
	check(worker.held() == 0, "nothing is held before an append arrives");
	check(worker.try_submit(a) == SubmitResult::Accepted && worker.busy(), "the first append persists");
	check(worker.held() == 0, "the persisting append is not held");
	std::size_t held_after_b = 0, held_after_c = 0;
	for (Receive* next : {&b, &c}) {
		for (unsigned turn = 0; turn < 100 && worker.try_submit(*next) != SubmitResult::Accepted; ++turn) { worker.run_one({100, 100}); drain(); }
		(next == &b ? held_after_b : held_after_c) = worker.held();
	}
	if (batch_bytes) { check(held_after_b == 1 && held_after_c == 1, "held() counts one Receive per sender while a persist is outstanding"); }
	else { check(held_after_b == 0 && held_after_c == 0, "held() stays 0 without batching"); }
	for (unsigned turn = 0; turn < 100 && answered.size() < 3; ++turn) { worker.run_one({100, 100}); drain(); }
	check(worker.held() == 0, "held() returns to 0 once the frames step");
	return {worker.storage_frontier().sequence - before, answered};
}
void follower_batching() {
	const auto [held, held_answers] = follower_appends(1 << 20);
	const auto [plain, plain_answers] = follower_appends(0);
	const std::set<Token> all{41, 42, 43};
	check(held_answers == all && plain_answers == all, "every append is answered, held or not");
	check(held < plain, "held appends take fewer storage appends");
}

// The snapshot and source API on a worker that is unopened, closed, fenced, or handed an id
// it does not own: each answers without touching storage.
void worker_api_guards() {
	{
		SnapshotFixture::Directory directory("unopened"); auto io = std::make_shared<FaultIO>(directory.path);
		Worker unopened(io, SnapshotFixture::fixed(), SnapshotFixture::quota(), limits(), compact, {4, 1}, SnapshotLimits{7, 100000});
		check(unopened.role() == Role::Follower && !unopened.busy() && unopened.term() == 0 && !unopened.membership() && unopened.committed() == 0 &&
			unopened.applied_index() == 0 && unopened.retained_log_bytes() == 0 && unopened.retired_log_bytes() == 0 && unopened.retired_log_entries() == 0 &&
			unopened.base_index() == 0 && unopened.base_boundary() == LogBoundary{} && unopened.epoch() == 0 && !unopened.ready(), "an unopened worker reports an empty follower");
		check(throws([&] { unopened.run_one({0, 100}); }), "an unopened worker refuses a turn");
		unopened.applied({1}); unopened.application_failed(1, "none"); check(!unopened.fenced() && !unopened.reserve_checkpoint(5), "an unopened worker ignores application reports and reserves nothing");
		auto refused = [&](WorkerLimits scheduling, kronuz::journal::AdmissionLimits admission = SnapshotFixture::quota()) {
			return throws([&] { Worker bad(io, SnapshotFixture::fixed(), admission, limits(), compact, scheduling); });
		};
		auto few_slots = SnapshotFixture::quota(); few_slots.control_slots = 2; auto few_tickets = SnapshotFixture::quota(); few_tickets.maximum_tickets = 4;
		check(refused({0, 1}) && refused({1048577, 1}) && refused({4, 0}) && refused({4, 4097}) && refused({4, 1}, few_slots) && refused({4, 1}, few_tickets),
			"a worker needs bounded scheduling, three control slots, and five tickets");
		FaultIO borrowed(directory.path);
		check(throws([&] { Worker bad(borrowed, SnapshotFixture::fixed(), SnapshotFixture::quota(), limits(), compact, {4, 1, true}); }) &&
			throws([&] { Worker bad(borrowed, SnapshotFixture::fixed(), SnapshotFixture::quota(), limits(), compact, {4, 1, false, true}); }), "borrowed IO cannot run asynchronous storage");
	}
	SnapshotFixture owner("guards-owner"), other("guards-other");
	auto id = owner.worker.reserve_snapshot(owner.context("data")); check(id.has_value(), "the owner reserves a snapshot");
	if (!id) { return; }
	auto& worker = other.worker;
	auto bad = [&](auto edit) { auto context = other.context("data"); edit(context); return throws([&] { worker.reserve_snapshot(context); }); };
	check(bad([](SnapshotContext& c) { c.request = 0; }) && bad([](SnapshotContext& c) { c.transfer = 0; }) && bad([](SnapshotContext& c) { c.leader_term = 0; }) &&
		bad([](SnapshotContext& c) { c.descriptor.term = 2; }) && bad([](SnapshotContext& c) { c.authenticated_peer = 1; }) && bad([](SnapshotContext& c) { c.authenticated_peer = 0; }),
		"a snapshot sender context needs a request, a transfer, a term at or above the image's, and another peer");
	check(worker.consume_validation(*id, 1) == ValidationAck::Stale && worker.validation_succeeded(*id, 1) == ValidationAck::Stale &&
		!worker.snapshot_validated(*id) && !worker.snapshot_canceling(*id) && !worker.snapshot_context(*id) &&
		worker.snapshot_activated(*id, 1) == ValidationAck::Stale && worker.snapshot_activation_failed(*id, 1) == ValidationAck::Stale &&
		worker.cancel_snapshot(*id) == CancelResult::Stale && throws([&] { worker.offer_snapshot_chunk(*id, 0, "data", true); }), "another worker's snapshot id is stale");
	check(worker.source_peer_failed(2) == ValidationAck::NotReady, "a peer with no source has nothing to fail");
	check(worker.retained_log_bytes() == 0 && worker.retired_log_bytes() == 0 && worker.retired_log_entries() == 0 && worker.base_boundary() == LogBoundary{} && worker.ready(),
		"an opened worker with an empty log reports none");
	worker.applied({0}); worker.application_failed(0, "stale"); check(!worker.fenced(), "stale application reports change nothing");
	check(!owner.worker.reserve_checkpoint(100), "one checkpoint or snapshot at a time");
	if (auto checkpoint = worker.reserve_checkpoint(5)) {
		check(throws([&] { worker.offer_application_chunk(*checkpoint, "image", true); }), "application chunks wait for the capture");
		check(throws([&] { worker.attach_capture(*checkpoint, {70, 0, 1}); }) && throws([&] { worker.attach_capture(*checkpoint, {70, 1, 0}); }), "a capture names a boundary");
		worker.attach_capture(*checkpoint, {70, 1, 1});
		check(throws([&] { worker.offer_application_chunk(*checkpoint, "too long", true); }), "an application chunk stays within the reserved image");
		check(worker.cancel_checkpoint(*checkpoint) == CancelResult::Canceled, "an idle checkpoint cancels");
	} else { check(false, "a healthy worker reserves a checkpoint"); }
	if (auto earlier = worker.reserve_snapshot(other.context("data"))) {
		check(worker.cancel_snapshot(*earlier) == CancelResult::Canceled && worker.take_snapshot_result(), "an idle snapshot cancels with a result");
		auto later = worker.reserve_snapshot(other.context("data")); check(later.has_value(), "a later snapshot reserves");
		check(!worker.snapshot_validated(*earlier) && !worker.snapshot_canceling(*earlier) && !worker.snapshot_context(*earlier) &&
			worker.cancel_snapshot(*earlier) == CancelResult::Stale, "an earlier snapshot id of the same worker is stale");
		if (later) { check(worker.snapshot_context(*later).has_value() && !worker.snapshot_validated(*later), "the current snapshot reports its context, unvalidated"); worker.cancel_snapshot(*later); worker.take_snapshot_result(); }
		if (auto local = worker.reserve_checkpoint(5)) {
			check(!worker.snapshot_context(*earlier) && worker.checkpoint_active(*local), "a local checkpoint has no snapshot context"); worker.cancel_checkpoint(*local);
		}
	} else { check(false, "a healthy worker reserves a snapshot"); }
	auto& w = owner.worker;
	check(throws([&] { w.offer_snapshot_chunk(*id, 1, "data", true); }) && throws([&] { w.offer_snapshot_chunk(*id, 0, "", false); }) &&
		throws([&] { w.offer_snapshot_chunk(*id, 0, "dat", true); }) && throws([&] { w.offer_snapshot_chunk(*id, 0, std::string(65537, 'x')); }),
		"snapshot input is sequential, bounded, and ends exactly at the image's size");
	check(w.validation_succeeded(*id, 1) == ValidationAck::NotReady && w.consume_validation(*id, 1) == ValidationAck::Stale, "validation answers follow the snapshot's phase");
	w.close(); w.applied({1}); w.application_failed(1, "closing");
	check(!w.reserve_checkpoint(5) && !w.fenced(), "a closing worker reserves nothing and ignores application reports");
	check(w.consume_validation(*id, 1) == ValidationAck::NotReady && w.validation_succeeded(*id, 1) == ValidationAck::NotReady && w.request_install(*id) == SubmitResult::Busy &&
		w.snapshot_activation_failed(*id, 1) == ValidationAck::NotReady && w.offer_snapshot_chunk(*id, 0, "data", true).result == SubmitResult::Busy && !w.snapshot_activation(),
		"a closing worker accepts no snapshot progress");
	SnapshotChannel doomed(worker); Identity l{}, r{}; l[0] = 'l'; r[0] = 'r'; TrustedSession open{2, l, r}; doomed.register_session(open);
	// A granted pre-vote starts a campaign, whose durable term meets the failing sync.
	other.io.fail_sync = true; worker.try_submit(Tick{1000, 100}); worker.run_one({1000, 100}); worker.take_actions();
	worker.try_submit(Receive{2, PreVoteResponse{worker.term(), worker.term() + 1, true}});
	for (unsigned turn = 0; turn < 50 && !worker.fenced(); ++turn) { worker.run_one({1000, 100}); worker.take_actions(); }
	check(worker.fenced(), "a failed sync fences the worker");
	check(worker.consume_validation(*id, 1) == ValidationAck::Fenced && worker.validation_succeeded(*id, 1) == ValidationAck::Fenced && worker.request_install(*id) == SubmitResult::Fenced &&
		worker.snapshot_activated(*id, 1) == ValidationAck::Fenced && worker.snapshot_activation_failed(*id, 1) == ValidationAck::Fenced &&
		worker.source_peer_failed(2) == ValidationAck::Fenced && worker.run_one({0, 100}) == TurnResult::Fenced && !worker.snapshot_source(), "a fenced worker answers Fenced");
	worker.applied({1}); worker.application_failed(1, "fenced"); std::string frame(12, 'X');
	check(doomed.receive(open, std::span<const char>(frame.data(), frame.size())).result == TransferReceive::Closed && !doomed.outbound(), "a fenced worker's channel closes its sessions");
}

// A receiving transfer refuses chunks it does not own or that break its sequence, and holds
// a second Begin while one is in progress.
void receiving_protocol() {
	SnapshotFixture fixture("receiving-protocol"); SnapshotChannel channel(fixture.worker);
	Identity local{}, remote{}, third{}; local[0] = 'l'; remote[0] = 'r'; third[0] = 't';
	TrustedSession a{2, local, remote}, b{3, local, third};
	auto fixed = fixture.worker.configuration(); const TransferEnvelope envelope{fixed.cluster, fixed.configuration, remote, local, 2, 1, {1, 17, {1, 1}}};
	auto other_key = envelope; other_key.key.transfer = 18;
	auto from_b = envelope; from_b.source = 3; from_b.source_session = third;
	auto begin = [&](const TransferEnvelope& e) { return encode_transfer(TransferKind::Begin, e, encode_snapshot(fixture.context("data").descriptor, *fixture.worker.snapshot_policy())); };
	auto send = [&](const TrustedSession& session, const std::string& bytes) { return channel.receive(session, std::span<const char>(bytes.data(), bytes.size())).result; };
	auto drain_output = [&] { while (auto output = channel.outbound()) { channel.consume_output(output->token, output->bytes.size()); } };
	auto start = [&] {
		channel.register_session(a); channel.register_session(b);
		bool owned = send(a, begin(envelope)) == TransferReceive::Accepted && channel.incoming_snapshot().has_value(); drain_output(); return owned;
	};
	auto finish = [&] {
		channel.session_closed(a); channel.session_closed(b);
		for (unsigned turn = 0; turn < 100 && !(channel.drained() && !fixture.worker.pending_snapshot_result()); ++turn) { fixture.pump(); channel.run_one({0, 100}); }
		check(channel.drained() && !fixture.worker.fenced(), "a refused transfer drains without fencing");
	};
	auto chunk = [&](const TransferEnvelope& e, std::uint64_t offset, std::string_view payload, bool final) { return encode_transfer(TransferKind::Chunk, e, transfer_chunk_body(9, offset, payload, final)); };
	check(start() && send(a, chunk(other_key, 0, "data", true)) == TransferReceive::Closed, "a Chunk for another transfer closes the session"); finish();
	check(start() && send(a, chunk(envelope, 1, "ata", true)) == TransferReceive::Closed, "a Chunk out of sequence closes the session"); finish();
	check(start() && send(a, chunk(envelope, 0, "datum", true)) == TransferReceive::Closed, "a Chunk past the image closes the session"); finish();
	check(start() && send(a, chunk(envelope, 0, "", false)) == TransferReceive::Closed, "an empty non-final Chunk closes the session"); finish();
	check(start() && send(a, chunk(envelope, 0, "data", true)) == TransferReceive::Accepted && send(a, chunk(envelope, 4, "", true)) == TransferReceive::Closed,
		"a Chunk after the final one closes the session"); finish();
	check(start() && send(b, begin(from_b)) == TransferReceive::Busy, "a Begin from another session waits while one transfer is in progress"); finish();
	check(start() && send(a, begin(other_key)) == TransferReceive::Busy, "a Begin for another transfer waits while one is in progress"); finish();
	auto conflicting = encode_transfer(TransferKind::Begin, envelope, encode_snapshot(fixture.context("datb").descriptor, *fixture.worker.snapshot_policy()));
	check(start() && send(a, conflicting) == TransferReceive::Closed, "a repeated Begin with another descriptor closes the session"); finish();
	SnapshotFixture disabled("reception-disabled", std::nullopt); SnapshotChannel refusing(disabled.worker); refusing.register_session(a);
	auto bytes = encode_transfer(TransferKind::Begin, envelope, encode_snapshot(fixture.context("data").descriptor, *fixture.worker.snapshot_policy()));
	check(refusing.receive(a, std::span<const char>(bytes.data(), bytes.size())).result == TransferReceive::Closed, "a worker without snapshot reception refuses a Begin");
}

void founding_and_join_records() {
 auto directory = std::filesystem::current_path() / ".scratch" / ("worker-founding-" + std::to_string(::getpid()));
 std::filesystem::create_directories(directory); ::chmod(directory.c_str(), 0700);
 struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{directory};
 FixedConfiguration three = configuration(); three.voters = {1, 2, 3};
 Membership witness{{{1, 1, MemberRole::Voter}, {2, 2, MemberRole::Voter}, {3, 3, MemberRole::Witness}}, 4, 0};
 FixedConfiguration joiner = configuration(); joiner.local = 7; joiner.voters.clear();
 for (bool join : {false, true}) {
  auto path = directory / (join ? "join" : "found"); std::filesystem::create_directories(path); ::chmod(path.c_str(), 0700);
  auto io = std::make_shared<kronuz::journal::PosixIO>(path, full_flush);
  auto& config = join ? joiner : three;
  {
   Worker worker(io, config, admission(), limits(), compact);
   if (!join) { worker.found(witness); }
   Identity id{}; id[0] = join ? 'J' : 'W'; worker.create(id);
   for (unsigned turn = 0; !worker.ready() && turn < 100; ++turn) { worker.run_one({turn, 100}); }
   check(worker.ready(), "a founding or joining worker initializes");
   worker.close(); while (!worker.drained()) { worker.run_one({0, 100}); }
  }
  Worker recovered(io, config, admission(), limits(), compact); recovered.recover([](auto&) {});
  for (unsigned turn = 0; !recovered.ready() && turn < 100; ++turn) { recovered.run_one({turn, 100}); }
  auto m = recovered.membership();
  check(recovered.ready() && m && (join ? m->members.empty() : *m == witness), join ? "a joiner recovers from its join record" : "a 2 + witness group recovers its roles");
  recovered.close(); while (!recovered.drained()) { recovered.run_one({0, 100}); }
 }
 Worker bad(std::make_shared<kronuz::journal::PosixIO>(directory, full_flush), three, admission(), limits(), compact);
 Membership wrong{{{1, 1, MemberRole::Voter}, {2, 2, MemberRole::Voter}, {4, 4, MemberRole::Witness}}, 5, 0};
 check(throws([&] { bad.found(wrong); }), "founding roles must name the configured voters");
 Membership greedy{{{1, 1, MemberRole::Voter}, {2, 2, MemberRole::Voter}, {3, 3, MemberRole::Witness}}, 4, 0};
 greedy.limits = limits(); greedy.limits->command_bytes = limits().command_bytes * 2; greedy.limits->rpc_bytes = limits().rpc_bytes * 2; greedy.limits->log_bytes = limits().log_bytes * 2;
 check(throws([&] { bad.found(greedy); }), "founding limits above the node's are refused");
 Membership moved{{{1, 1, MemberRole::Voter}, {2, 2, MemberRole::Voter}, {3, 9, MemberRole::Witness}}, 10, 0};
 Membership learner{{{1, 1, MemberRole::Voter}, {2, 2, MemberRole::Voter}, {3, 3, MemberRole::Learner}}, 4, 0};
 Membership leaving{{{1, 1, MemberRole::Voter}, {2, 2, MemberRole::Voter}, {3, 3, MemberRole::Witness}}, 4, 3};
 check(throws([&] { bad.found(moved); }) && throws([&] { bad.found(learner); }) && throws([&] { bad.found(leaving); }),
  "founding members are first incarnations, none a learner, none leaving");
 {
  auto path = directory / "maximum-founders"; std::filesystem::create_directories(path); ::chmod(path.c_str(), 0700);
  auto io = std::make_shared<kronuz::journal::PosixIO>(path, full_flush);
  auto fixed = configuration(); fixed.voters.clear();
  for (NodeId id = 1; id <= 31; ++id) { fixed.voters.push_back(id); }
  auto small = limits(); small.voters = small.members = 31;
  small.command_bytes = 1; small.rpc_bytes = membership_bytes(31); small.log_bytes = 2048;
  small.log_entries = 2; small.control_entries = small.rpc_entries = 1;
  auto founding = fixed_membership(fixed); founding.limits = small;
  WorkerLimits scheduling; scheduling.retained = {1, 2048, 2, small.rpc_bytes, 1};
  check(encode_initialization(fixed, founding).size() == storage_detail::maximum_initialization_size,
   "maximum founding record includes configuration and membership framing");
  for (bool reopen : {false, true}) {
   Worker worker(io, fixed, admission(), small, compact, scheduling);
   if (reopen) { worker.recover([](auto&) {}); }
   else { worker.found(founding); Identity identity{}; identity[0] = 'M'; worker.create(identity); }
   for (unsigned turn = 0; turn < 100 && !worker.ready() && !worker.fenced(); ++turn) { worker.run_one({turn, 100}); }
   check(worker.ready() && !worker.fenced(), "founding record survives an RPC-sized retained batch envelope");
   worker.close(); while (!worker.drained()) { worker.run_one({0, 100}); }
  }
 }
}

// A group on a journal host refuses a configuration whose largest record does not fit one
// empty segment of the host's turn log (the operating limits, follower batching included).
void batch_turn_room() {
	namespace j = kronuz::journal;
	namespace fl = kronuz::faultlab;
	const j::TurnLogOptions turns{16 * 1024, 1024, 1, 4, 4096};
	const j::AdmissionLimits quota{{4u << 20, 4096}, {64 * 1024, 3}, {256 * 1024, 4}, 16, 3};
	const auto room = j::turn_log_detail::turn_room(turns.segment_bytes, turns.block_bytes);
	// The largest rpc_bytes whose batch of 8 entries still fits the room.
	const std::size_t fits = room - j::turn_log_detail::record_cost(0) - storage_batch_size(true, true, 8);
	auto attempt = [&](std::size_t rpc_bytes, WorkerLimits scheduling = {16, 128}) -> std::string {
		fl::filesystem disk; disk.make_directory("host"); j::Host host(std::make_shared<fl::io>(disk, "host"), {'T', 'R', 'M'}, j::HostOptions{1, turns});
		Limits l; l.command_bytes = 1024; l.rpc_bytes = rpc_bytes; l.log_bytes = 1u << 20; l.log_entries = 64; l.control_entries = 4; l.rpc_entries = 8;
		try { Worker worker(host, 1, configuration(), quota, l, compact, scheduling); return {}; }
		catch (const std::invalid_argument& error) { return error.what(); }
	};
	const std::string refusal = "worker batch exceeds the host's turn room";
	check(attempt(fits).empty(), "a batch that fills the host's turn room is accepted");
	check(attempt(fits + 1) == refusal, "a batch one byte past the host's turn room is refused");
	check(attempt(16384) == refusal, "a 16 KiB rpc batch is refused on 16 KiB segments");
	check(attempt(4096).empty(), "a 4 KiB rpc batch fits 16 KiB segments");
	WorkerLimits merging{16, 128}; merging.follower_batch_entries = 8; merging.follower_batch_bytes = fits + 1;
	check(attempt(4096, merging) == refusal, "follower batching past the turn room is refused");
}

// A4: the continuation pack the control pool must fund is a campaigning Tick's three appends
// (ballot 34, NoOp 43 and commit 34 bytes) at journal's append footprint, 24 + n bytes and no
// entry since journal:bef285c (an append is its batch and one barrier: no manifest).
// With these limits an rpc_entries append (130 bytes, a 154-byte peak) stays below the sum.
void continuation_pack_size() {
	const auto pack = Worker::continuation_pack(limits(), {});
	check(pack == kronuz::journal::StorageResources{3 * 24 + 34 + 43 + 34, 0} && pack.logical_bytes == 183,
		"the continuation pack is 183 bytes in 0 entries, not " + std::to_string(pack.logical_bytes) + " in " + std::to_string(pack.entries));
	SnapshotFixture::Directory directory("continuation-pack"); auto io = std::make_shared<FaultIO>(directory.path);
	auto fits = [&](kronuz::journal::StorageResources pool) {
		auto quota = admission(); quota.control_pool = pool;
		return !throws([&] { Worker w(io, SnapshotFixture::fixed(), quota, limits(), compact, {4, 1}); });
	};
	check(fits({183, 0}) && !fits({182, 0}) && !fits({182, 3}), "validate_configuration funds exactly that pack: 183 bytes, not one less");
}
