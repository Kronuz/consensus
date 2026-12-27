// The Worker suite's shared fixtures: the check counters, the fixed configuration and limits, the faulting IO and the snapshot fixture
#pragma once

#include "consensus/worker.h"
#include "consensus/snapshot_channel.h"
#include <deque>
#include <chrono>
#include <fstream>
#include <sys/resource.h>
#include "completion/posix.h"
#include "faultlab/faultfs.h"
#include <iostream>
#include <map>
#include <functional>
#include <ctime>


using namespace kronuz::consensus;

namespace worker_test_detail {
constexpr kronuz::journal::PosixIOOptions full_flush{kronuz::journal::FlushMode::full};
inline int checks = 0, failures = 0;
inline bool admission_benchmark = false;
inline void check(bool value, std::string_view message) { ++checks; if (!value) { ++failures; std::cerr << "FAIL: " << message << '\n'; } }
template <class F> bool throws(F&& function) { try { function(); return false; } catch (const std::exception&) { return true; } }
// The tests run on a compact timing profile; the library default is Track C's R4 profile.
constexpr Timing compact{20, 40, 100, 200, 60000};
inline FixedConfiguration configuration() { FixedConfiguration result; result.local = 1; result.voters = {1}; result.cluster[0] = 'C'; result.configuration[0] = 'V'; return result; }
// A lone voter elects itself lazily (docs/mechanisms/lazy-noop.md); a fixture that needs an entry
// of the term asks its leader for the NoOp once.
inline void request_noop(Worker& worker, bool& asked) {
	if (!asked && worker.role() == Role::Leader) { asked = worker.try_submit(AppendNoOp{0x6e6f6f70}) == SubmitResult::Accepted; }
}
inline Limits limits() { Limits result; result.command_bytes = 1024; result.rpc_bytes = 2048; result.log_bytes = 4096; result.log_entries = 32; result.control_entries = 4; result.rpc_entries = 4; return result; }
inline kronuz::journal::AdmissionLimits admission() { return {{4000, 100}, {2000, 3}, {1000, 4}, 5, 3}; }
class FaultIO final : public kronuz::journal::IO {
public:
	explicit FaultIO(const std::filesystem::path& directory) : backend(directory, full_flush) {}
	// The next barrier fails: a directory sync, or a data sync, an append's one barrier (journal:bef285c).
	bool fail_sync = false; unsigned syncs_until_failure = 0;
	bool fail_read = false, read_failure_after = false, corrupt_payload_read = false;
	std::size_t artifact_read_chunk = 65536;
	unsigned payload_reads = 0, artifact_opens = 0;
	unsigned scans = 0, artifacts = 0, directory_syncs = 0;
	auto acquire_owner(bool create) -> std::unique_ptr<kronuz::journal::OwnerLock> override { return backend.acquire_owner(create); }
	auto open_existing(std::string_view name) -> std::unique_ptr<kronuz::journal::File> override {
		auto file = backend.open_existing(name);
		if (name.starts_with("artifact-")) { ++artifact_opens; return std::make_unique<ReadFile>(*this, std::move(file)); }
		return file;
	}
	auto create_exclusive(std::string_view name) -> std::unique_ptr<kronuz::journal::File> override { auto file = backend.create_exclusive(name); if (name.starts_with("artifact-")) { ++artifacts; } return file; }
	void replace(std::string_view source, std::string_view destination) override { backend.replace(source, destination); }
	void remove(std::string_view name) override { backend.remove(name); }
	auto scan_directory() -> std::unique_ptr<kronuz::journal::DirectoryCursor> override { ++scans; return backend.scan_directory(); }
	auto entry_footprint(std::string_view name) -> std::optional<kronuz::journal::EntryFootprint> override { return backend.entry_footprint(name); }
	auto open_reclaim_candidate(std::string_view name) -> std::unique_ptr<kronuz::journal::File> override { return backend.open_reclaim_candidate(name); }
	auto open_existing_read_only(std::string_view name) -> std::unique_ptr<kronuz::journal::File> override { return backend.open_existing_read_only(name); }
	auto open_reclaim_candidate_read_only(std::string_view name) -> std::unique_ptr<kronuz::journal::File> override { return backend.open_reclaim_candidate_read_only(name); }
	void open_existing_read_only_into(std::string_view name, kronuz::journal::File& destination) override { backend.open_existing_read_only_into(name, destination); }
	bool open_reclaim_candidate_read_only_into(std::string_view name, kronuz::journal::File& destination) override { return backend.open_reclaim_candidate_read_only_into(name, destination); }
	void sync_directory() override { barrier("directory"); backend.sync_directory(); ++directory_syncs; }
	void sync_data_files(std::span<kronuz::journal::File* const> files) override { barrier("data"); backend.sync_data_files(files); }
	void flush_device() override { backend.flush_device(); }
private:
	void barrier(std::string_view kind) {
		if (fail_sync || (syncs_until_failure && --syncs_until_failure == 0)) { fail_sync = false; throw std::runtime_error("injected worker " + std::string(kind) + " barrier failure"); }
	}
	class ReadFile final : public kronuz::journal::File {
	public:
		ReadFile(FaultIO& owner, std::unique_ptr<kronuz::journal::File> file) : owner_(owner), file_(std::move(file)) {}
		std::uint64_t size() override { return file_->size(); }
		std::size_t read_at(std::uint64_t offset, std::span<char> bytes) override {
			if (offset >= kronuz::journal::detail::artifact_header_size) { ++owner_.payload_reads; }
			bool fail = std::exchange(owner_.fail_read, false);
			if (fail && !owner_.read_failure_after) { throw std::runtime_error("injected read failure before effect"); }
			auto count = file_->read_at(offset, bytes.first(std::min(bytes.size(), owner_.artifact_read_chunk)));
			if (owner_.corrupt_payload_read && offset >= kronuz::journal::detail::artifact_header_size && count) { bytes[0] ^= 1; }
			if (fail) { throw std::runtime_error("injected read failure after effect"); } return count;
		}
		std::size_t write_at(std::uint64_t offset, std::string_view bytes) override { return file_->write_at(offset, bytes); }
		void truncate(std::uint64_t size) override { file_->truncate(size); }
		void sync() override { file_->sync(); }
	private: FaultIO& owner_; std::unique_ptr<kronuz::journal::File> file_;
	};
	kronuz::journal::PosixIO backend;
};

inline void start_single(Worker& worker, char storage) {
	kronuz::journal::Identity identity{}; identity[0] = storage; worker.create(identity);
	for (unsigned turn = 0; turn < 100 && !worker.ready(); ++turn) { worker.run_one({100, 100}); }
	worker.try_submit(Start{}); worker.try_submit(Tick{100, 100});
	bool asked = false;
	for (unsigned turn = 0; turn < 100 && worker.applied_index() < 1; ++turn) {
		request_noop(worker, asked);
		worker.run_one({100, 100});
		for (const auto& action : worker.take_actions()) { if (auto batch = std::get_if<Committed>(&action)) { worker.applied({batch->entries.back().index}); } }
	}
	check(worker.ready() && worker.applied_index() == 1, "checkpoint fixture starts a durable applied leader");
}

struct SnapshotFixture {
	struct Directory {
		std::filesystem::path path;
		explicit Directory(std::string name) : path(std::filesystem::current_path() / ".scratch" / ("worker-snapshot-" + name + "-" + std::to_string(::getpid()))) {
			std::filesystem::create_directories(path.parent_path());
			if (!std::filesystem::create_directory(path)) { throw std::runtime_error("snapshot fixture directory exists"); } ::chmod(path.c_str(), 0700);
		}
		~Directory() { std::filesystem::remove_all(path); }
	};
	static FixedConfiguration fixed() { auto result = configuration(); result.voters = {1, 2, 3}; return result; }
	static kronuz::journal::AdmissionLimits quota() { return {{512 * 1024, 4096}, {16 * 1024, 3}, {128 * 1024, 4}, 8, 3}; }
	Directory directory; std::shared_ptr<FaultIO> owned_io; FaultIO& io; Worker worker; bool unexpected_install = false; std::string application_state;
	explicit SnapshotFixture(std::string name, std::optional<SnapshotLimits> snapshots = SnapshotLimits{7, 100000}, kronuz::journal::AdmissionLimits capacity = quota(), bool start = true, bool async = false, const Timing& timing = compact)
		: directory(std::move(name)), owned_io(std::make_shared<FaultIO>(directory.path)), io(*owned_io), worker(owned_io, fixed(), capacity, limits(), timing, {4, 1, false, async}, snapshots) {
		kronuz::journal::Identity identity{}; identity[0] = 'S'; worker.create(identity);
		for (unsigned turn = 0; turn < 100 && !worker.ready(); ++turn) { worker.run_one({0, 100}); if (auto job = worker.take_io_operation()) { kronuz::journal::drive_synchronously(*job); } }
		if (start) { worker.try_submit(Start{}); drain(); }
	}
	void drain() {
		for (const auto& action : worker.take_actions()) {
			unexpected_install |= std::holds_alternative<PersistInstall>(action) || std::holds_alternative<ActivateInstall>(action) || std::holds_alternative<InstallCompleted>(action) || std::holds_alternative<CheckpointPublished>(action);
			if (auto range = std::get_if<Committed>(&action)) {
				for (const auto& entry : range->entries) { if (entry.kind == EntryKind::Command) { application_state += "/" + entry.payload; } }
				worker.applied({range->entries.back().index});
			}
		}
	}
	std::uint64_t staged_bytes() const {
		std::uint64_t total = 0;
		for (const auto& entry : std::filesystem::directory_iterator(directory.path)) { if (entry.path().filename().string().starts_with("artifact-")) { total += entry.file_size(); } }
		return total;
	}
	void pump() { worker.run_one({0, 100}); if (auto job = worker.take_io_operation()) { kronuz::journal::drive_synchronously(*job); } drain(); }
	SnapshotContext context(std::string_view payload) {
		auto configuration = fixed(); return {2, 1, 13, 17, {configuration.cluster, configuration.configuration, 7, 1, 1, payload.size(), kronuz::journal::crc32c(payload)}};
	}
	void send(const SnapshotId& id, std::string_view payload) {
		std::uint64_t offset = 0; bool final = false;
		for (unsigned turn = 0; turn < 1000 && !final; ++turn) {
			auto count = std::min<std::size_t>(payload.size() - offset, 65536);
			auto result = worker.offer_snapshot_chunk(id, offset, payload.substr(static_cast<std::size_t>(offset), count), offset + count == payload.size());
			if (result.result == SubmitResult::Accepted) { offset = result.next_offset; final = offset == payload.size(); }
			else { pump(); }
		}
		check(final, "snapshot reception accepts the complete exact input stream");
	}
};

inline Token validate_incoming(SnapshotFixture& fixture, const SnapshotId& id, std::string_view payload) {
	fixture.send(id, payload); Token eof = 0;
	for (unsigned turn = 0; turn < 200 && !eof; ++turn) {
		fixture.pump(); if (auto view = fixture.worker.validation_chunk()) {
			if (view->verified_eof) { eof = view->chunk; }
			fixture.worker.consume_validation(id, view->chunk);
		}
	}
	check(eof && fixture.worker.validation_succeeded(id, eof) == ValidationAck::Accepted, "installation fixture reaches consumed integrity EOF and semantic validation"); return eof;
}

// Returns the turns the leader held a snapshot source; window is D18's chunks in flight, and
// rtt delivers the receiver's frames every rtt turns, modelling a round trip.
inline unsigned binary_transfer_integration(std::size_t length, unsigned mode = 0, bool measure = false, bool async = false, std::uint32_t window = 1, std::uint64_t receiver_timeout = 60000, unsigned rtt = 1) {
	using Clock = std::chrono::steady_clock;
	struct Node {
		SnapshotFixture::Directory directory; std::shared_ptr<FaultIO> owned_io; FaultIO& io; Worker worker; SnapshotChannel transfer;
		std::deque<Receive> messages; std::string application, candidate; Token eof = 0;
		Node(NodeId id, std::size_t size, unsigned mode, bool async, std::uint32_t window, std::uint64_t timeout) : directory("binary-" + std::to_string(size) + "-" + std::to_string(mode) + (window > 1 ? "-w" + std::to_string(window) : "") + (async ? "-a" : "") + "-" + std::to_string(id)), owned_io(std::make_shared<FaultIO>(directory.path)), io(*owned_io),
			worker(owned_io, [&] { auto fixed = SnapshotFixture::fixed(); fixed.local = id; return fixed; }(), {{1024ull * 1024 * 1024, 4096}, {16 * 1024, 3}, {256ull * 1024 * 1024, 4}, 8, 3}, limits(), compact, {4, 1, false, async}, SnapshotLimits{7, 128ull * 1024 * 1024, window}), transfer(worker, timeout) {
			kronuz::journal::Identity identity{}; identity[0] = static_cast<char>(id); worker.create(identity);
			for (unsigned turn = 0; turn < 100 && !worker.ready(); ++turn) { worker.run_one({0, 100}); if (auto job = worker.take_io_operation()) { kronuz::journal::drive_synchronously(*job); } }
			worker.try_submit(Start{}); worker.take_actions();
		}
	};
	Node leader(1, length, mode, async, window, 60000), receiver(2, length, mode, async, window, receiver_timeout), healthy(3, length, mode, async, window, 60000); std::array<Node*, 3> nodes{&leader, &receiver, &healthy};
	std::string image(length, 'i'); leader.application = image; healthy.application = image;
	Identity first{}, second{}; first[0] = 'a'; second[0] = 'b'; TrustedSession outgoing{2, first, second}, incoming{1, second, first};
	leader.transfer.register_session(outgoing); receiver.transfer.register_session(incoming);
	bool opened_peer = false, installed_result = false, suffix = false, proposed = false, disturbed = false;
	std::uint64_t leader_offset = 0; std::string duplicate_begin; bool duplicated = false; std::optional<CheckpointId> capture;
	std::size_t offered = 0, wire_bytes = 0, maximum_buffers = 0, allocated_buffers = 0, queue_peak = 0, peak_flights = 0; std::uint64_t clock = 100; unsigned sourcing = 0;
	auto start = Clock::now(); auto cpu_start = std::clock(); Token observed_leader = 0, observed_receiver = 0;
	auto drain = [&](Node& node) {
		for (const auto& action : node.worker.take_actions()) {
			if (auto fenced = std::get_if<Fenced>(&action)) { std::cerr << "binary node " << node.worker.configuration().local << ": " << fenced->reason << "\n"; }
			if (auto range = std::get_if<Committed>(&action)) { for (const auto& entry : range->entries) { if (entry.kind == EntryKind::Command) { node.application += "/" + entry.payload; } } node.worker.applied({range->entries.back().index}); }
			if (auto send = std::get_if<Send>(&action)) {
				if (!opened_peer && (send->peer == 2 || node.worker.configuration().local == 2)) { continue; }
				auto destination = nodes.at(static_cast<std::size_t>(send->peer - 1)); destination->messages.push_back({node.worker.configuration().local, send->message}); queue_peak = std::max(queue_peak, destination->messages.size());
				check(destination->messages.size() <= 64, "integration host keeps ordinary RPC queue bounded");
			}
		}
	};
	auto wire = [&](Node& from, Node& to, TrustedSession session, Token& observed) {
		auto output = from.transfer.outbound(); if (!output) { return; }
		if (observed != output->token) {
			observed = output->token; auto frame = decode_transfer(std::string_view(output->bytes.data(), output->bytes.size()));
			if (&from == &leader && frame.kind == TransferKind::Begin && mode == 0 && !measure) { duplicate_begin.assign(output->bytes.data(), output->bytes.size()); }
			if (frame.kind == TransferKind::Result && static_cast<unsigned char>(frame.body[0]) == static_cast<unsigned char>(TransferOutcome::Installed)) {
				installed_result = true;
				if (mode == 2 && !disturbed) { from.transfer.consume_output(output->token, output->bytes.size()); disturbed = true; leader_offset = 60040; return; }
			}
		}
		auto count = std::min(output->bytes.size(), length > 65553 ? std::size_t{32768} : std::size_t{127});
		auto input = to.transfer.receive(session, output->bytes.first(count)); check(input.result != TransferReceive::Closed, "trusted partial binary delivery stays open");
		if (input.consumed) { from.transfer.consume_output(output->token, input.consumed); wire_bytes += input.consumed; }
	};
	for (unsigned turn = 0; turn < 100000; ++turn) {
		clock = 100 + turn / 20; if (leader.worker.snapshot_source()) { ++sourcing; }
		for (auto node : nodes) {
			if (!node->messages.empty()) { auto result = node->worker.try_submit(node->messages.front()); if (result == SubmitResult::Accepted) { node->messages.pop_front(); } }
			node->worker.run_one({node == &receiver && !opened_peer ? 0 : clock + (node == &leader ? leader_offset : 0), node == &leader ? 100u : 200u}); if (auto job = node->worker.take_io_operation()) { kronuz::journal::drive_synchronously(*job); } drain(*node);
		}
		if (!capture && !opened_peer && leader.worker.applied_index() == 1) { capture = leader.worker.reserve_checkpoint(length); if (capture) { leader.worker.attach_capture(*capture, {1000, 1, leader.worker.term()}); } }
		if (capture && !opened_peer && offered <= length) {
			auto count = std::min<std::size_t>(65536, length - offered); auto result = leader.worker.offer_application_chunk(*capture, std::string_view(image).substr(offered, count), offered + count == length);
			if (result == SubmitResult::Accepted) { offered += count; if (offered == length) { ++offered; } }
		}
		if (leader.worker.base_index() == 1) { opened_peer = true; }
		if (leader.worker.snapshot_source() && !proposed) { if (leader.worker.try_submit(Propose{2000, "tail"}) == SubmitResult::Accepted) { proposed = true; } drain(leader); }
		if (mode == 3) { if (auto result = receiver.worker.pending_snapshot_result(); result && result->reason == SnapshotReason::Installed) { installed_result = true; } }
		leader.transfer.run_one({clock + leader_offset, 100}); receiver.transfer.run_one({clock, 200});
		if (mode == 3 && !disturbed && receiver.worker.storage_frontier().checkpoint) {
			leader.transfer.session_closed(outgoing); receiver.transfer.session_closed(incoming);
			first[0] = 'x'; second[0] = 'y'; outgoing = {2, first, second}; incoming = {1, second, first};
			leader.transfer.register_session(outgoing); receiver.transfer.register_session(incoming); disturbed = true;
		}
		if (mode == 3) { if (auto result = receiver.worker.pending_snapshot_result(); result && result->reason == SnapshotReason::Installed) { installed_result = true; } }
		wire(leader, receiver, incoming, observed_leader); if (turn % rtt == 0) { wire(receiver, leader, outgoing, observed_receiver); }
		if (!duplicated && !duplicate_begin.empty() && receiver.transfer.incoming_snapshot() && !receiver.transfer.outbound()) { auto repeated = receiver.transfer.receive(incoming, std::span<const char>(duplicate_begin.data(), duplicate_begin.size())); wire_bytes += repeated.consumed; check(repeated.consumed == duplicate_begin.size() && repeated.result == TransferReceive::Accepted, "duplicate Begin traverses active real Workers before transfer completion"); duplicated = true; }
		if (auto view = receiver.worker.validation_chunk()) {
			check(view->offset == receiver.candidate.size(), "binary receiver validates exact candidate offsets"); receiver.candidate.append(view->bytes.data(), view->bytes.size());
			receiver.worker.consume_validation(view->snapshot, view->chunk); if (view->verified_eof) { receiver.eof = view->chunk; receiver.worker.validation_succeeded(view->snapshot, view->chunk); }
			if (mode == 1 && !disturbed && !view->verified_eof) {
				auto previous = incoming; leader.transfer.session_closed(outgoing); receiver.transfer.session_closed(incoming);
				first[0] = 'x'; second[0] = 'y'; outgoing = {2, first, second}; incoming = {1, second, first};
				leader.transfer.register_session(outgoing); receiver.transfer.register_session(incoming);
				check(receiver.transfer.receive(previous, {}).result == TransferReceive::Closed && !receiver.worker.fenced(), "old session callback cannot consume new connection state");
				receiver.candidate.clear(); receiver.eof = 0; disturbed = true;
			}
		}
		if (auto activation = receiver.worker.snapshot_activation()) { check(receiver.eof && receiver.candidate == image, "actual binary transfer reaches validated exact image before activation"); if (mode == 5) {
			check(receiver.worker.cancel_snapshot(activation->snapshot) == CancelResult::TooLate, "published activation failure fixture cannot cancel its installation");
			check(receiver.worker.snapshot_activation_failed(activation->snapshot, activation->token) == ValidationAck::Accepted && receiver.worker.fenced(), "matching activation failure fences actual binary receiver");
			receiver.transfer.run_one({clock, 200});
			check(receiver.transfer.drained() && !receiver.transfer.incoming_snapshot() && !receiver.transfer.outbound() && !receiver.transfer.session_open(incoming) && receiver.transfer.retained_bytes() == 0, "fenced TooLate installation releases channel ownership without emitting a result");
			leader.transfer.session_closed(outgoing); return sourcing;
		} receiver.application = std::move(receiver.candidate); receiver.worker.snapshot_activated(activation->snapshot, activation->token); }
		maximum_buffers = std::max(maximum_buffers, leader.transfer.retained_bytes() + receiver.transfer.retained_bytes()); peak_flights = std::max(peak_flights, leader.transfer.chunks_in_flight());
		allocated_buffers = std::max(allocated_buffers, leader.transfer.buffer_capacity() + receiver.transfer.buffer_capacity() + leader.worker.snapshot_buffer_capacity() + receiver.worker.snapshot_buffer_capacity());
		// Each node has applied the tail at 2: mode 2's clock jump re-elects the leader, which may
		// apply its new no-op at 3 before the others apply 2.
		if (installed_result && receiver.worker.applied_index() >= 2 && leader.worker.applied_index() >= 2 && healthy.worker.applied_index() >= 2) { suffix = true; break; }
		if (leader.worker.fenced() || receiver.worker.fenced() || healthy.worker.fenced()) { break; }
	}
	if (!suffix) { std::cerr << "binary progress: bytes=" << wire_bytes << " capture=" << bool(capture) << " base=" << leader.worker.base_index() << " term=" << leader.worker.term() << " role=" << int(leader.worker.role()) << " commit=" << leader.worker.committed() << " receiver=" << receiver.worker.applied_index() << " healthy=" << healthy.worker.applied_index() << " source=" << bool(leader.worker.snapshot_source()) << "\n"; }
	check(installed_result && suffix && receiver.application == image + "/tail" && leader.application == receiver.application && healthy.application == receiver.application && !leader.worker.snapshot_source(), "receiver-generated durable Installed result advances real sender flight and ordinary suffix produces exact application state");
	check(queue_peak <= 64 && maximum_buffers <= maximum_transfer_bytes * 2 + 400, "binary stop-and-wait retains bounded frame storage independently of image size");
	check(peak_flights <= window && (window == 1 || rtt == 1 || length < 4 * 65536 || peak_flights > 1), "a windowed sender keeps several chunks in flight, never more than its window");
	auto elapsed = std::chrono::duration<double>(Clock::now() - start).count(); auto cpu = double(std::clock() - cpu_start) / CLOCKS_PER_SEC; rusage usage{}; getrusage(RUSAGE_SELF, &usage);
	if (!measure) { return sourcing; }
	std::ofstream measurements(std::filesystem::current_path() / ".scratch" / "snapshot-transfer-benchmark.csv", std::ios::app);
	measurements << length << ',' << elapsed << ',' << cpu << ',' << wire_bytes << ',' << maximum_buffers << ',' << allocated_buffers << ',' << usage.ru_maxrss << ',' << leader.io.payload_reads << ',' << receiver.io.payload_reads << '\n';
	return sourcing;
}
}  // namespace worker_test_detail

// The cases each piece defines, which main runs.
void terminal_original_settlement();
void terminal_checkpoint_originals();
void terminal_output_and_dispatch_failure();
void completion_appends();
void completion_storage();
void retired_completion_worker();
void completion_channel_cancellation();
void terminal_reclamation_original();
void terminal_snapshot_readback();
void completion_snapshot_readback();
void terminal_published_activation();
void real_worker();
void partial_control_pack();
void failures_and_multi_action_output();
void interrupted_initialization();
void follower_batching();
void worker_api_guards();
void receiving_protocol();
void founding_and_join_records();
void batch_turn_room();
void continuation_pack_size();
void checkpoint_crash_and_progress();
void preparation_preserves_protocol_timers();
void maintenance_preserves_protocol_timers();
void checkpoint_cancellation_and_completion();
void retained_checkpoint_funding();
void worker_repair();
void checkpoint_faults();
void checkpoint_format_recovery();
void snapshot_reception_and_validation();
void snapshot_policy_and_rejection();
void snapshot_cancellation_phases();
void snapshot_read_faults();
void snapshot_restart_cleanup();
void snapshot_protocol_progress();
void snapshot_installation();
void snapshot_rejection_branches();
void snapshot_old_application();
void snapshot_install_reopening();
void committed_membership_install();
void snapshot_install_admission();
void snapshot_publication_faults();
void install_position(bool async);
void worker_rejoin_by_install();
void owned_snapshot_sources();
void source_verification_progress(bool async);
void windowed_snapshot_transfer();
void legacy_source_export_rejection();
void binary_channel_validation();
void hostile_transfer_frames();
void channel_dispatch_and_unstarted_result();
void binary_transfer_codec();
void snapshot_senders();
void follower_batch_lease_guard(bool batch);
void lease_cover();
void lease_slot();
void held_chain_capture();
void lease_install();
