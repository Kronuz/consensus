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
namespace {
constexpr kronuz::journal::PosixIOOptions full_flush{kronuz::journal::FlushMode::full};
int checks = 0, failures = 0;
bool admission_benchmark = false;
void check(bool value, std::string_view message) { ++checks; if (!value) { ++failures; std::cerr << "FAIL: " << message << '\n'; } }
template <class F> bool throws(F&& function) { try { function(); return false; } catch (const std::exception&) { return true; } }
// The tests run on a compact timing profile; the library default is Track C's R4 profile.
constexpr Timing compact{20, 40, 100, 200, 60000};
FixedConfiguration configuration() { FixedConfiguration result; result.local = 1; result.voters = {1}; result.cluster[0] = 'C'; result.configuration[0] = 'V'; return result; }
// A lone voter elects itself lazily (docs/mechanisms/lazy-noop.md); a fixture that needs an entry
// of the term asks its leader for the NoOp once.
void request_noop(Worker& worker, bool& asked) {
	if (!asked && worker.role() == Role::Leader) { asked = worker.try_submit(AppendNoOp{0x6e6f6f70}) == SubmitResult::Accepted; }
}
Limits limits() { Limits result; result.command_bytes = 1024; result.rpc_bytes = 2048; result.log_bytes = 4096; result.log_entries = 32; result.control_entries = 4; result.rpc_entries = 4; return result; }
kronuz::journal::AdmissionLimits admission() { return {{4000, 100}, {2000, 3}, {1000, 4}, 5, 3}; }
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
void start_single(Worker& worker, char storage) {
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

Token validate_incoming(SnapshotFixture& fixture, const SnapshotId& id, std::string_view payload) {
	fixture.send(id, payload); Token eof = 0;
	for (unsigned turn = 0; turn < 200 && !eof; ++turn) {
		fixture.pump(); if (auto view = fixture.worker.validation_chunk()) {
			if (view->verified_eof) { eof = view->chunk; }
			fixture.worker.consume_validation(id, view->chunk);
		}
	}
	check(eof && fixture.worker.validation_succeeded(id, eof) == ValidationAck::Accepted, "installation fixture reaches consumed integrity EOF and semantic validation"); return eof;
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

// Returns the turns the leader held a snapshot source; window is D18's chunks in flight, and
// rtt delivers the receiver's frames every rtt turns, modelling a round trip.
unsigned binary_transfer_integration(std::size_t length, unsigned mode = 0, bool measure = false, bool async = false, std::uint32_t window = 1, std::uint64_t receiver_timeout = 60000, unsigned rtt = 1) {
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


// Read leases with follower batching (D15): an append held while a batch persists steps at its own
// receipt, so the vote guard runs from it. b, stamped 500, is held while a, stamped 100, persists:
// a pre-vote stamped 550 is refused, as it is with b unheld.
void follower_batch_lease_guard(bool batch) {
	SnapshotFixture::Directory directory(std::string("lease-held-") + (batch ? "batch" : "plain"));
	auto io = std::make_shared<FaultIO>(directory.path);
	WorkerLimits scheduling{4, 1, false, false};
	scheduling.follower_batch_bytes = batch ? (1 << 20) : 0;
	scheduling.follower_batch_entries = batch ? 64 : 0;
	const Timing lease{20, 40, 100, 200, 60000, false, 10000};
	Worker worker(io, SnapshotFixture::fixed(), SnapshotFixture::quota(), limits(), lease, scheduling);
	kronuz::journal::Identity identity{}; identity[0] = 'B'; worker.create(identity);
	for (unsigned turn = 0; turn < 100 && !worker.ready(); ++turn) { worker.run_one({0, 100}); if (auto job = worker.take_io_operation()) { kronuz::journal::drive_synchronously(*job); } }
	worker.try_submit(Start{});
	std::set<Token> answered; std::optional<bool> granted;
	auto drain = [&] {
		for (const auto& action : worker.take_actions()) {
			if (auto send = std::get_if<Send>(&action)) {
				if (auto r = std::get_if<AppendResponse>(&send->message); r && r->success) { answered.insert(r->rpc); }
				if (auto r = std::get_if<PreVoteResponse>(&send->message)) { granted = r->granted; }
			}
			if (auto range = std::get_if<Committed>(&action)) { worker.applied({range->entries.back().index}); }
		}
	};
	drain();
	Receive a{2, AppendRequest{1, 41, 0, 0, 0, 0, {{1, 1, EntryKind::Command, "a"}}}, {}, 100};
	Receive b{2, AppendRequest{1, 42, 1, 1, 0, 0, {{2, 1, EntryKind::Command, "b"}}}, {}, 500};
	const std::string mode = batch ? "batched" : "unbatched";
	check(worker.try_submit(a) == SubmitResult::Accepted && worker.busy(), mode + ": the first append persists");
	for (unsigned turn = 0; turn < 100 && worker.try_submit(b) != SubmitResult::Accepted; ++turn) { worker.run_one({100, 100}); drain(); }
	for (unsigned turn = 0; turn < 100 && (answered.size() < 2 || worker.busy()); ++turn) { worker.run_one({100, 100}); drain(); }
	check(answered == std::set<Token>{41, 42}, mode + ": both appends answered");
	Receive prevote{3, PreVoteRequest{2, 2, 1}, {}, 550};
	for (unsigned turn = 0; turn < 100 && worker.try_submit(prevote) != SubmitResult::Accepted; ++turn) { worker.run_one({100, 100}); drain(); }
	for (unsigned turn = 0; turn < 20 && !granted; ++turn) { worker.run_one({100, 100}); drain(); }
	check(granted && !*granted, mode + ": the append stamped 500 guards a pre-vote stamped 550: " + (granted ? (*granted ? "granted" : "refused") : "unanswered"));
}

// Read leases without follower batching: a held append gives way to any later append of its term
// from its leader, covering it or not (the held one, never stepped whole, is a message lost, resent
// after rpc_timeout), so the link reads on; a frame of another term or kind waits with the host
// (docs/mechanisms/read-lease.md, "The lease step").
void lease_cover() {
	SnapshotFixture::Directory directory("lease-cover");
	auto io = std::make_shared<FaultIO>(directory.path);
	const Timing lease{20, 40, 100, 200, 60000, false, 10000};
	Worker worker(io, SnapshotFixture::fixed(), SnapshotFixture::quota(), limits(), lease, WorkerLimits{4, 1, false, false});
	kronuz::journal::Identity identity{}; identity[0] = 'C'; worker.create(identity);
	for (unsigned turn = 0; turn < 100 && !worker.ready(); ++turn) { worker.run_one({0, 100}); if (auto job = worker.take_io_operation()) { kronuz::journal::drive_synchronously(*job); } }
	worker.try_submit(Start{});
	std::map<Token, Index> answered;  // rpc -> the highest index a success acknowledged
	std::set<Token> refused;  // rpcs answered with a refusal
	auto drain = [&] {
		for (const auto& action : worker.take_actions()) {
			if (auto send = std::get_if<Send>(&action)) {
				if (auto r = std::get_if<AppendResponse>(&send->message)) {
					if (r->success) { answered[r->rpc] = std::max(answered[r->rpc], r->matched); } else { refused.insert(r->rpc); }
				}
			}
			if (auto range = std::get_if<Committed>(&action)) { worker.applied({range->entries.back().index}); }
		}
	};
	auto settle = [&] { for (unsigned turn = 0; turn < 100; ++turn) { worker.run_one({100, 100}); drain(); } };
	auto submit = [&](Receive receive) { Event event = std::move(receive); const auto result = worker.try_submit_retained(event); drain(); return result; };
	auto entry = [](Index i, const char* p) { return Entry{i, 1, EntryKind::Command, p}; };
	drain();
	check(submit(Receive{2, AppendRequest{1, 41, 0, 0, 0, 0, {entry(1, "a")}}, {}, 100}) == SubmitResult::Accepted, "cover: entry 1 is taken");
	settle();
	check(!worker.busy() && answered[41] == 1, "cover: entry 1 and term 1 are durable");
	check(submit(Receive{2, AppendRequest{1, 42, 1, 1, 1, 0, {entry(2, "b")}}, {}, 200}) == SubmitResult::Accepted && worker.busy(), "cover: entry 2 persists");
	check(submit(Receive{2, AppendRequest{1, 43, 2, 1, 2, 0, {}}, {}, 210}) == SubmitResult::Accepted, "cover: a heartbeat with commit 2 to learn is held");
	check(submit(Receive{2, AppendRequest{1, 44, 2, 1, 2, 0, {entry(3, "c")}}, {}, 220}) == SubmitResult::Accepted, "cover: the next append, which covers it, takes its place");
	check(answered[43] == 1 && answered[44] == 1, "cover: both were answered at arrival for the durable 1: " + std::to_string(answered[43]) + ", " + std::to_string(answered[44]));
	settle();
	check(!worker.busy() && worker.last_index() == 3 && answered[44] == 3 && answered[43] == 1,
		"cover: the covering append steps whole, the heartbeat it replaced never: last " + std::to_string(worker.last_index()) + ", answers " + std::to_string(answered[44]) + ", " + std::to_string(answered[43]));
	check(worker.committed() == 2, "cover: the commit the heartbeat taught is learned from its replacement: " + std::to_string(worker.committed()));
	// A later append that does not cover the held one replaces it too: the held one is lost.
	check(submit(Receive{2, AppendRequest{1, 46, 3, 1, 2, 0, {entry(4, "d")}}, {}, 300}) == SubmitResult::Accepted, "replace: entry 4 is taken");
	for (unsigned turn = 0; turn < 8 && !worker.busy(); ++turn) { worker.run_one({100, 100}); drain(); }  // held while maintenance is owed
	check(worker.busy() && worker.last_index() == 4, "replace: entry 4 persists");
	check(submit(Receive{2, AppendRequest{1, 47, 4, 1, 3, 0, {}}, {}, 310}) == SubmitResult::Accepted && answered[47] == 3, "replace: a heartbeat with commit 3 to learn is answered 3 and held: " + std::to_string(answered[47]));
	check(submit(Receive{2, AppendRequest{1, 48, 5, 1, 2, 0, {entry(6, "f")}}, {}, 320}) == SubmitResult::Accepted && !answered.count(48) && !refused.count(48),
		"replace: an append past it, covering nothing and teaching less, takes its place unanswered");
	settle();
	check(!worker.busy() && worker.last_index() == 4 && answered[46] == 4 && refused.count(48) && answered[47] == 3 && worker.committed() == 2,
		"replace: entry 4 is durable, the replacement steps whole and is refused past the log, the heartbeat it replaced never steps: last " + std::to_string(worker.last_index()) +
		", committed " + std::to_string(worker.committed()));
	check(submit(Receive{2, AppendRequest{1, 50, 4, 1, 3, 0, {}}, {}, 330}) == SubmitResult::Accepted, "replace: the leader's resend is taken");
	settle();
	check(worker.committed() == 3 && answered[50] == 4, "replace: the resend teaches commit 3: " + std::to_string(worker.committed()));
	// Another term: 2, re-elected in term 2, sends a heartbeat that replaces its held term-1 one.
	check(submit(Receive{2, AppendRequest{1, 51, 4, 1, 3, 0, {entry(5, "e")}}, {}, 400}) == SubmitResult::Accepted, "another term: entry 5 is taken");
	for (unsigned turn = 0; turn < 8 && !worker.busy(); ++turn) { worker.run_one({100, 100}); drain(); }
	check(worker.busy() && worker.last_index() == 5, "another term: entry 5 persists");
	check(submit(Receive{2, AppendRequest{1, 52, 5, 1, 4, 0, {}}, {}, 410}) == SubmitResult::Accepted && answered[52] == 4, "another term: a heartbeat with commit 4 to learn is answered 4 and held: " + std::to_string(answered[52]));
	check(submit(Receive{2, AppendRequest{2, 53, 5, 1, 4, 0, {}}, {}, 420}) == SubmitResult::Accepted && !answered.count(53) && !refused.count(53),
		"another term: a term-2 heartbeat, no lease part in a term not yet durable, takes its place unanswered");
	settle();
	check(worker.term() == 2 && answered[53] == 5 && answered[52] == 4 && worker.committed() == 4,
		"another term: it steps whole in term 2, answered 5, commit 4 learned; the one it replaced never steps: term " + std::to_string(worker.term()) + ", answers " +
		std::to_string(answered[53]) + ", " + std::to_string(answered[52]) + ", committed " + std::to_string(worker.committed()));
}

// A Worker on faultfs whose storage operations the test finishes, or holds while `hold`.
struct SlotNode {
	SnapshotFixture::Directory directory;
	std::shared_ptr<FaultIO> io;
	Worker worker;
	std::shared_ptr<kronuz::journal::IOOperation> job;
	bool hold = false;
	std::function<bool(const std::shared_ptr<kronuz::journal::IOOperation>&)> hold_if;  // holds the operations it names too
	std::uint64_t now = 100;
	std::map<Token, std::vector<AppendResponse>> answered;  // each rpc's answers, in order
	std::optional<bool> granted;  // the last pre-vote answered
	std::vector<std::pair<NodeId, AppendRequest>> sent;
	std::vector<ReadIndexRequest> read_requests;  // its forwarded reads
	std::vector<std::pair<NodeId, ReadIndexResponse>> read_answers;  // a leader's answers to forwarded reads
	std::map<RequestId, Index> ready;  // ReadReady
	std::map<RequestId, RejectReason> rejected;
	std::vector<Receive> responses;  // the peers' answers to what it sent, while `respond`
	bool respond = false, respond_entries = true;  // answer appends with entries too
	SlotNode(std::string name, std::size_t burst, const Timing& timing, std::size_t batch_bytes = 0)
		: directory(std::move(name)), io(std::make_shared<FaultIO>(directory.path)),
		  worker(io, SnapshotFixture::fixed(), SnapshotFixture::quota(), limits(), timing, WorkerLimits{burst, 1, false, true, batch_bytes, batch_bytes ? 64u : 0u}) {
		kronuz::journal::Identity identity{}; identity[0] = 'S'; worker.create(identity);
		for (unsigned t = 0; t < 100 && !worker.ready(); ++t) { turn(); }
		worker.try_submit(Start{11}); drain();
	}
	void drain() {
		Index committed = 0;
		for (const auto& action : worker.take_actions()) {
			if (auto range = std::get_if<Committed>(&action)) { committed = range->entries.back().index; }
			if (auto r = std::get_if<ReadReady>(&action)) { ready[r->request] = r->index; }
			if (auto r = std::get_if<Reject>(&action)) { rejected[r->request] = r->reason; }
			auto send = std::get_if<Send>(&action);
			if (!send) { continue; }
			if (auto r = std::get_if<AppendResponse>(&send->message)) { answered[r->rpc].push_back(*r); }
			if (auto r = std::get_if<PreVoteResponse>(&send->message)) { granted = r->granted; }
			if (auto r = std::get_if<AppendRequest>(&send->message)) { sent.emplace_back(send->peer, *r); }
			if (auto r = std::get_if<ReadIndexRequest>(&send->message)) { read_requests.push_back(*r); }
			if (auto r = std::get_if<ReadIndexResponse>(&send->message)) { read_answers.emplace_back(send->peer, *r); }
			if (!respond) { continue; }
			if (auto pre = std::get_if<PreVoteRequest>(&send->message)) { responses.push_back(Receive{send->peer, PreVoteResponse{pre->term - 1, pre->term, true}, {}, now}); }
			if (auto vote = std::get_if<VoteRequest>(&send->message)) { responses.push_back(Receive{send->peer, VoteResponse{vote->term, true}, {}, now}); }
			if (auto a = std::get_if<AppendRequest>(&send->message); a && (respond_entries || a->entries.empty())) {
				const auto matched = a->previous + a->entries.size();
				responses.push_back(Receive{send->peer, AppendResponse{a->term, a->rpc, true, matched, matched + 1, a->read_probe, std::nullopt, a->start}, {}, now});
			}
		}
		if (committed) { worker.applied({committed}); }
	}
	// Finishes the operation outstanding unless held, submits the peers' answers, runs one turn and
	// takes the operation it started.
	TurnResult turn() {
		if (!job) { job = worker.take_io_operation(); }
		if (job && !hold && !(hold_if && hold_if(job))) { kronuz::journal::drive_synchronously(*job); job.reset(); }
		std::vector<Receive> refused;
		for (auto& answer : std::exchange(responses, {})) {
			Event event = answer;
			if (worker.try_submit_retained(event) != SubmitResult::Accepted) { refused.push_back(std::move(answer)); }
		}
		drain();
		responses.insert(responses.begin(), refused.begin(), refused.end());
		const auto result = worker.run_one({now, 100}); drain();
		if (!job) { job = worker.take_io_operation(); }
		return result;
	}
	// Runs until nothing is outstanding or runnable.
	void settle() {
		hold = false;
		for (unsigned t = 0; t < 200; ++t) { turn(); if (!job && !worker.busy() && !worker.runnable() && responses.empty()) { break; } }
	}
	SubmitResult submit(NodeId from, Message message, std::uint64_t at) {
		Event event = Receive{from, std::move(message), {}, at};
		const auto result = worker.try_submit_retained(event); drain(); return result;
	}
	// The newest answer to `rpc`: its matched index, "a refusal", or "none".
	std::string last(Token rpc) {
		const auto& all = answered[rpc];
		return all.empty() ? std::string("none") : all.back().success ? std::to_string(all.back().matched) : std::string("a refusal");
	}
};

// Read leases: the Worker's one rule by value (docs/mechanisms/read-lease.md, "The lease step").
// A frame it cannot step now has its lease part stepped at once (one needing no storage whole); a
// done one is Accepted; any other takes its sender's slot, replacing the frame there. The slot holds
// while the Worker waits on its own storage with the Core idle, while a checkpoint prepares or holds
// the Core with its capture, not only while the Core persists; only a done frame passes a held one
// on its link; a held frame waits while the Worker's output does, and steps whole once the Worker
// can; a leader holds answers the same way; a compacted follower's keepalive is done; a leader owing
// its checkpoint's cutover keeps its keepalives.
void lease_slot() {
	const Timing lease{20, 40, 100, 200, 60000, false, 10000};
	const auto entry = [](Index i, const char* p) { return Entry{i, 1, EntryKind::Command, p}; };
	{
		SlotNode a("lease-slot-storage", 16, lease);
		check(a.submit(2, AppendRequest{1, 41, 0, 0, 0, 0, {entry(1, "a")}}, 100) == SubmitResult::Accepted, "slot, storage: entry 1 is taken");
		a.settle();
		check(!a.worker.busy() && a.last(41) == "1", "slot, storage: entry 1 and term 1 are durable");
		a.hold = true;
		for (unsigned t = 0; t < 64 && !(a.job && !a.worker.busy()); ++t) { a.turn(); }
		check(a.job && !a.worker.busy(), "slot, storage: a maintenance operation is outstanding, the Core idle");
		check(a.submit(2, AppendRequest{1, 50, 0, 0, 0, 0, {}}, 200) == SubmitResult::Accepted && a.last(50) == "0", "slot, storage: a keepalive is answered 0 and done: " + a.last(50));
		check(a.submit(2, AppendRequest{1, 51, 1, 1, 1, 0, {entry(2, "b")}}, 210) == SubmitResult::Accepted && a.last(51) == "1", "slot, storage: an append adding 2 is answered 1 and held: " + a.last(51));
		check(!a.worker.busy() && a.worker.last_index() == 1, "slot, storage: the held append waits while the Worker does");
		check(a.submit(2, AppendRequest{1, 52, 0, 0, 0, 0, {}}, 220) == SubmitResult::Accepted && a.last(52) == "0", "slot, storage: a keepalive behind it is answered and done: " + a.last(52));
		check(a.submit(2, AppendRequest{1, 53, 2, 1, 1, 0, {entry(3, "c")}}, 230) == SubmitResult::Accepted && a.last(53) == "none",
			"slot, storage: an append past it, covering nothing, takes its place unanswered (past the log): " + a.last(53));
		check(a.submit(3, PreVoteRequest{2, 5, 1}, 240) == SubmitResult::Accepted && a.granted && !*a.granted,
			"slot, storage: a pre-vote, which needs no storage, is stepped whole at once: refused by the vote guard, done");
		a.hold = false;
		for (unsigned t = 0; t < 200 && a.last(53) == "none"; ++t) { a.turn(); }
		check(a.last(53) == "a refusal" && a.last(51) == "1" && a.answered[51].size() == 1 && a.worker.last_index() == 1,
			"slot, storage: once the operation ends the replacement steps whole, refused past the log; the append it replaced never steps: " + a.last(53) + ", " + a.last(51));
		check(a.submit(2, AppendRequest{1, 54, 1, 1, 1, 0, {entry(2, "b")}}, 250) == SubmitResult::Accepted, "slot, storage: the leader's resend of 2 is taken");
		a.settle();
		check(a.submit(2, AppendRequest{1, 55, 2, 1, 1, 0, {entry(3, "c")}}, 260) == SubmitResult::Accepted, "slot, storage: and its resend of 3");
		a.settle();
		check(a.last(54) == "2" && a.last(55) == "3" && a.worker.last_index() == 3, "slot, storage: entries 2 and 3 are durable: " + a.last(54) + ", " + a.last(55));
	}
	{
		SlotNode b("lease-slot-batch", 1048576, lease);
		check(b.submit(2, AppendRequest{1, 41, 0, 0, 0, 0, {entry(1, "a")}}, 100) == SubmitResult::Accepted, "slot, own batch: entry 1 is taken");
		b.settle();
		b.hold = true;
		check(b.submit(2, AppendRequest{1, 42, 1, 1, 1, 0, {entry(2, "b")}}, 200) == SubmitResult::Accepted && b.last(42) == "1", "slot, own batch: entry 2 is stepped, answered 1 at once: " + b.last(42));
		b.turn();
		check(b.worker.busy() && b.job, "slot, own batch: entry 2 persists (D 1)");
		check(b.submit(2, AppendRequest{1, 43, 2, 1, 1, 0, {}}, 210) == SubmitResult::Accepted && b.last(43) == "1", "slot, own batch: a heartbeat verifying 2, past D, is answered 1 and held: " + b.last(43));
		check(b.submit(2, AppendRequest{1, 44, 1, 1, 2, 0, {entry(2, "b")}}, 220) == SubmitResult::Accepted && b.last(44) == "1", "slot, own batch: a resend of 2 with commit 2 covers it, answered 1: " + b.last(44));
		check(b.submit(2, AppendRequest{1, 45, 0, 0, 0, 0, {}}, 230) == SubmitResult::Accepted && b.last(45) == "0", "slot, own batch: a keepalive is answered and done: " + b.last(45));
		check(b.submit(2, AppendRequest{1, 46, 2, 1, 2, 0, {entry(3, "c")}}, 240) == SubmitResult::Accepted && b.last(46) == "1",
			"slot, own batch: an append adding 3, covering nothing, is answered 1 and takes the resend's place: " + b.last(46));
		kronuz::journal::drive_synchronously(*b.job); b.job.reset();
		b.worker.run_one({100, 100}); b.worker.run_one({100, 100});  // the persist's end, then its completion: output the host has not taken
		check(!b.worker.runnable(), "slot, own batch: the held append waits while the Worker's output waits for its host");
		b.drain();
		check(b.worker.runnable(), "slot, own batch: then it is the Worker's work");
		b.settle();
		check(b.last(42) == "2" && b.last(46) == "3" && b.answered[44].size() == 1 && b.answered[43].size() == 1,
			"slot, own batch: 2's whole answer after its persist, the append holding the slot stepped whole, the resend and heartbeat it replaced never: " + b.last(42) + ", " +
			b.last(46) + ", " + std::to_string(b.answered[44].size()) + ", " + std::to_string(b.answered[43].size()));
		check(b.worker.committed() == 2 && b.worker.last_index() == 3, "slot, own batch: entry 3 is durable and commit 2 learned: " + std::to_string(b.worker.committed()));
		b.hold = true;
		check(b.submit(2, AppendRequest{1, 47, 3, 1, 3, 0, {}}, 300) == SubmitResult::Accepted && b.last(47) == "3", "slot, commit: a heartbeat teaching commit 3 is stepped, answered 3: " + b.last(47));
		b.turn();
		check(b.worker.busy() && b.job && b.worker.last_index() == 3, "slot, commit: commit 3 persists, the log unchanged (D 3)");
		check(b.submit(2, AppendRequest{1, 48, 2, 1, 3, 0, {entry(3, "c")}}, 310) == SubmitResult::Accepted && b.last(48) == "3", "slot, commit: entries present are answered 3 and done: " + b.last(48));
		check(b.submit(2, AppendRequest{1, 49, 3, 1, 3, 0, {entry(4, "d")}}, 320) == SubmitResult::Accepted && b.last(49) == "3", "slot, commit: an append adding 4 takes the slot the done one left, answered 3: " + b.last(49));
		kronuz::journal::drive_synchronously(*b.job); b.job.reset();
		b.worker.run_one({100, 100}); b.worker.run_one({100, 100}); b.drain();
		b.worker.run_one({100, 100}); b.drain();  // the application the commit allowed
		check(!b.worker.busy() && b.worker.last_index() == 3 && b.worker.runnable(), "slot, link: the Worker is idle, 4 still held");
		check(b.submit(2, TimeoutNow{1, 3, 9}, 325) == SubmitResult::Accepted, "slot, link: a TimeoutNow from its sender takes the held append's place");
		check(b.submit(2, AppendRequest{1, 50, 3, 1, 3, 0, {entry(4, "d")}}, 330) == SubmitResult::Accepted && b.last(50) == "3",
			"slot, link: a resend of 4 does not pass the held TimeoutNow: it takes its place, answered 3 at arrival: " + b.last(50));
		check(b.submit(2, AppendRequest{1, 51, 0, 0, 0, 0, {}}, 340) == SubmitResult::Accepted && b.last(51) == "0", "slot, link: a keepalive passes it, answered and done: " + b.last(51));
		b.settle();
		check(b.last(50) == "4" && b.answered[49].size() == 1 && b.answered[48].size() == 1, "slot, commit: the held resend steps whole, the append it replaced and the done one never again: " +
			b.last(50) + ", " + std::to_string(b.answered[49].size()) + ", " + std::to_string(b.answered[48].size()));
		check(b.worker.role() == Role::Follower && b.worker.term() == 1, "slot, link: the TimeoutNow it replaced never steps: no campaign, term " + std::to_string(b.worker.term()));
		check(b.submit(2, AppendRequest{1, 52, 4, 1, 3, 0, {entry(5, "e")}}, 350) == SubmitResult::Accepted, "slot, link: the next append is taken");
		b.settle();
		check(b.last(52) == "5", "slot: entry 5 is durable: " + b.last(52));
	}
	{
		SlotNode l("lease-slot-leader", 1048576, lease);
		l.respond = true;
		for (unsigned t = 0; t < 400 && (l.worker.role() != Role::Leader || l.worker.applied_index() < 1); ++t) { l.now += 5; l.turn(); }
		check(l.worker.role() == Role::Leader && l.worker.applied_index() >= 1, "slot, leader: 1 leads with its term's entry applied: role " + std::to_string(int(l.worker.role())) +
			", term " + std::to_string(l.worker.term()) + ", applied " + std::to_string(l.worker.applied_index()));
		for (unsigned t = 0; t < 40; ++t) { l.now += 5; l.turn(); }  // a lease from answered heartbeats
		l.respond_entries = false; l.sent.clear(); l.now += 5;  // its peers answer heartbeats only; x's flights leave after every one
		check(l.worker.try_submit(Propose{1, "x"}) == SubmitResult::Accepted, "slot, leader: x is proposed");
		const auto flight = [&](NodeId peer, Index last) -> std::optional<AppendRequest> {
			for (const auto& [to, r] : l.sent) { if (to == peer && !r.entries.empty() && r.entries.back().index == last) { return r; } }
			return std::nullopt;
		};
		Index x = 0;
		for (unsigned t = 0; t < 20 && !(x && flight(2, x) && flight(3, x)); ++t) { l.turn(); x = l.worker.last_index(); }
		const auto f2 = flight(2, x), f3 = flight(3, x);
		check(f2 && f3, "slot, leader: x persists and its flights go to 2 and 3");
		if (!f2 || !f3) { return; }
		l.hold = true;
		check(l.worker.try_submit(Propose{2, "y"}) == SubmitResult::Accepted, "slot, leader: y is proposed");
		for (unsigned t = 0; t < 4 && !l.job; ++t) { l.turn(); }
		check(l.worker.busy() && l.job && l.worker.last_index() == x + 1, "slot, leader: y persists while x's flights are out");
		const auto answer = [&](NodeId from, const AppendRequest& r, bool success, Index matched) {
			return l.submit(from, AppendResponse{r.term, r.rpc, success, matched, matched + 1, r.read_probe, std::nullopt, r.start}, l.now);
		};
		check(answer(2, *f2, true, x) == SubmitResult::Accepted && answer(3, *f3, true, x) == SubmitResult::Accepted, "slot, leader: both answers completing x's flights are held");
		check(l.worker.lease_until(l.worker.applied_index()) > l.now, "slot, leader: it holds its lease while y persists");
		check(l.worker.committed() < x, "slot, leader: nothing commits while y persists");
		check(answer(2, *f2, true, x) == SubmitResult::Accepted, "slot, leader: a later success replaces 2's held answer");
		check(answer(3, *f3, false, 0) == SubmitResult::Accepted, "slot, leader: a failure from 3 replaces its held success");
		check(answer(2, *f2, false, 0) == SubmitResult::Accepted && answer(2, *f2, true, x) == SubmitResult::Accepted, "slot, leader: from 2 a failure, then a success replacing it");
		check(l.submit(2, ReadIndexRequest{l.worker.term(), 5, 77}, l.now) == SubmitResult::Accepted, "slot, leader: 2's read index request, which needs no storage, is stepped whole, done");
		check(l.read_answers.empty(), "slot, leader: its probe waits for the persist's end");
		l.sent.clear(); l.now += 25; l.turn();
		std::optional<AppendRequest> keepalive;
		for (const auto& [to, r] : l.sent) { if (to == 2 && r.previous == 0 && r.entries.empty()) { keepalive = r; } }
		check(keepalive && l.worker.busy(), "slot, leader: it sends 2 a keepalive while y persists");
		if (keepalive) { check(answer(2, *keepalive, true, 0) == SubmitResult::Accepted, "slot, leader: the keepalive's answer is done, passing 2's held answer"); }
		// 3's failure rewinds it to x, resent at its retry (rpc_timeout).
		l.sent.clear(); l.hold = false;
		for (unsigned t = 0; t < 40 && !(l.worker.committed() >= x && flight(2, x + 1) && flight(3, x + 1)); ++t) { l.now += 5; l.turn(); }
		check(l.worker.committed() >= x, "slot, leader: once y persists 2's held success steps whole and x commits: " + std::to_string(l.worker.committed()));
		check(flight(2, x + 1) && flight(3, x + 1), "slot, leader: and y goes to 2 and 3");
		const auto from = [&](NodeId peer) { Index first = 0; for (const auto& [to, r] : l.sent) { if (to == peer && !r.entries.empty() && r.entries.back().index == x + 1) { first = r.entries.front().index; } } return first; };
		check(from(2) == x + 1 && from(3) && from(3) <= x, "slot, leader: 2's success stepped (y alone to 2), 3's failure stepped (rewound: x again to 3): " +
			std::to_string(from(2)) + ", " + std::to_string(from(3)));
		l.respond_entries = true;  // the flight carrying the read's probe is answered, resent after rpc_timeout
		for (unsigned t = 0; t < 40 && l.read_answers.empty(); ++t) { l.now += 5; l.turn(); }
		check(l.read_answers.size() == 1 && l.read_answers[0].second.token == 77 && l.read_answers[0].second.result == ReadIndexReply::Ready && l.read_answers[0].first == 2,
			"slot, leader: the read is answered Ready to 2 once a probe sent after it is acknowledged");
	}
	{
		// Burst 1: a maintenance operation starts at the turn after every completion, so the one after
		// x's commit starts with x's application owed and the Core idle.
		SlotNode m("lease-slot-maintenance", 1, lease);
		m.respond = true;
		for (unsigned t = 0; t < 800 && (m.worker.role() != Role::Leader || m.worker.applied_index() < 1); ++t) { m.now += 5; m.turn(); }
		check(m.worker.role() == Role::Leader && m.worker.applied_index() >= 1, "slot, maintenance: 1 leads with its term's entry applied");
		for (unsigned t = 0; t < 40; ++t) { m.now += 5; m.turn(); }
		const Index before = m.worker.committed();
		// Maintenance owed after every completion holds a proposal: retried as a host's writer does.
		SubmitResult proposed = SubmitResult::Busy;
		for (unsigned t = 0; t < 100 && proposed != SubmitResult::Accepted; ++t) {
			if ((proposed = m.worker.try_submit(Propose{1, "x"})) != SubmitResult::Accepted) { m.now += 1; m.turn(); }
		}
		check(proposed == SubmitResult::Accepted, "slot, maintenance: x is proposed between maintenance operations: " + std::to_string(int(proposed)));
		for (unsigned t = 0; t < 100 && !(m.worker.committed() > before && m.worker.applied_index() < m.worker.committed()); ++t) { m.now += 1; m.turn(); }
		const Index x = m.worker.committed();
		check(x > before && m.worker.applied_index() < x && !m.job, "slot, maintenance: x commits, its application owed: committed " + std::to_string(x) + ", applied " +
			std::to_string(m.worker.applied_index()) + ", operation " + std::to_string(bool(m.job)));
		m.hold = true; m.now += 1; m.turn();
		check(m.job && !m.worker.busy() && m.worker.applied_index() < x, "slot, maintenance: a maintenance operation starts first, the Core idle, x's application owed: operation " +
			std::to_string(bool(m.job)) + ", busy " + std::to_string(m.worker.busy()) + ", applied " + std::to_string(m.worker.applied_index()));
		check(m.worker.runnable(), "slot, maintenance: the owed application is the Worker's work");
		m.now += 1; m.turn();
		check(m.job && m.worker.applied_index() == x, "slot, maintenance: the Worker steps it while the operation is out: applied " + std::to_string(m.worker.applied_index()));
		const std::size_t from = m.sent.size(); std::size_t lapsed = 0;
		for (unsigned t = 0; t < 40; ++t) { m.now += 5; m.turn(); lapsed += m.worker.lease_until(m.worker.applied_index()) <= m.now; }
		std::map<NodeId, std::size_t> appends;
		for (std::size_t k = from; k < m.sent.size(); ++k) { ++appends[m.sent[k].first]; }
		check(m.job && appends[2] >= 9 && appends[3] >= 9, "slot, maintenance: it sends each peer an append each heartbeat while the operation is out: " + std::to_string(appends[2]) + ", " + std::to_string(appends[3]));
		check(lapsed == 0, "slot, maintenance: it holds its lease throughout: " + std::to_string(lapsed) + " turns without");
		m.settle();
		check(!m.job && m.worker.applied_index() == m.worker.committed(), "slot, maintenance: the operation ends and nothing is owed");
	}
	{
		// A checkpoint preparing, its operations between turns and the Core idle: a resend held while
		// its original persisted steps whole once the original completes, before the checkpoint's next
		// operation. The next flight and a keepalive behind it are answered at once.
		SlotNode p("lease-slot-checkpoint", 16, lease);
		check(p.submit(2, AppendRequest{1, 41, 0, 0, 1, 0, {entry(1, "a")}}, 100) == SubmitResult::Accepted, "slot, checkpoint: entry 1 and commit 1 are taken");
		p.settle();
		check(!p.worker.busy() && p.worker.committed() == 1 && p.worker.applied_index() == 1, "slot, checkpoint: entry 1 is durable, committed and applied");
		p.hold = true;
		check(p.submit(2, AppendRequest{1, 42, 1, 1, 1, 0, {entry(2, "b")}}, 200) == SubmitResult::Accepted && p.last(42) == "1", "slot, checkpoint: entry 2 is stepped, answered 1 at once: " + p.last(42));
		p.turn();
		check(p.worker.busy() && p.job, "slot, checkpoint: entry 2 persists (D 1)");
		check(p.submit(2, AppendRequest{1, 43, 1, 1, 1, 0, {entry(2, "b")}}, 210) == SubmitResult::Accepted && p.last(43) == "1", "slot, checkpoint: a resend of 2 is answered 1 and held: " + p.last(43));
		auto id = p.worker.reserve_checkpoint(16);
		check(bool(id), "slot, checkpoint: a checkpoint through 1 reserves its replacement");
		if (!id) { return; }
		p.worker.attach_capture(*id, {9001, 1, 1, p.worker.epoch()}); p.worker.offer_application_chunk(*id, "image", true);
		kronuz::journal::drive_synchronously(*p.job); p.job.reset();  // entry 2's persist ends
		for (unsigned t = 0; t < 16 && !(p.job && p.last(42) == "2"); ++t) { p.turn(); }
		check(p.job && !p.worker.busy() && p.worker.checkpoint_active(*id) && p.last(42) == "2" && p.answered[43].size() == 2 && p.last(43) == "2",
			"slot, checkpoint: entry 2's whole answer went, the held resend stepped whole before the checkpoint operation now outstanding with the Core idle: " + p.last(42) + ", " + p.last(43));
		const bool flight = p.submit(2, AppendRequest{1, 44, 2, 1, 1, 0, {entry(3, "c")}}, 300) == SubmitResult::Accepted;
		check(flight && p.last(44) == "2", "slot, checkpoint: the next flight is answered 2 at once: " + p.last(44));
		const bool keepalive = flight && p.submit(2, AppendRequest{1, 45, 0, 0, 0, 0, {}}, 310) == SubmitResult::Accepted;
		check(keepalive && p.last(45) == "0", "slot, checkpoint: a keepalive behind it is answered at once: " + p.last(45));
		p.settle();
		check(!p.worker.checkpoint_active(*id) && p.worker.base_index() == 1, "slot, checkpoint: the checkpoint completes: base " + std::to_string(p.worker.base_index()));
		check(p.last(44) == "3" && p.worker.last_index() == 3 && p.answered[43].size() == 2, "slot, checkpoint: the flight steps whole, the resend once: " + p.last(44));
	}
	{
		// A checkpoint's capture holds the Core from its cutover to its publication: the same.
		SlotNode q("lease-slot-capture", 16, lease);
		check(q.submit(2, AppendRequest{1, 41, 0, 0, 1, 0, {entry(1, "a")}}, 100) == SubmitResult::Accepted, "slot, capture: entry 1 and commit 1 are taken");
		q.settle();
		check(q.submit(2, AppendRequest{1, 42, 1, 1, 1, 0, {entry(2, "b")}}, 150) == SubmitResult::Accepted, "slot, capture: entry 2 is taken");
		q.settle();
		check(!q.worker.busy() && q.worker.last_index() == 2 && q.worker.committed() == 1, "slot, capture: 1..2 durable, commit 1");
		auto id = q.worker.reserve_checkpoint(16);
		check(bool(id), "slot, capture: a checkpoint through 1 reserves its replacement");
		if (!id) { return; }
		q.worker.attach_capture(*id, {9002, 1, 1, q.worker.epoch()}); q.worker.offer_application_chunk(*id, "image", true);
		for (unsigned t = 0; t < 64 && !q.worker.busy(); ++t) { q.turn(); }
		q.hold = true;
		check(q.worker.busy() && q.worker.checkpoint_active(*id) && q.worker.base_index() == 0, "slot, capture: the capture holds the Core, the checkpoint not yet published");
		check(q.submit(2, AppendRequest{1, 43, 1, 1, 2, 0, {entry(2, "b")}}, 200) == SubmitResult::Accepted && q.last(43) == "2",
			"slot, capture: a resend of 2 teaching commit 2 is answered 2 at once and held: " + q.last(43));
		const bool flight = q.submit(2, AppendRequest{1, 44, 2, 1, 2, 0, {entry(3, "c")}}, 210) == SubmitResult::Accepted;
		check(flight && q.last(44) == "2", "slot, capture: the next flight, not covering it, is answered 2 at once and takes its place: " + q.last(44));
		const bool keepalive = flight && q.submit(2, AppendRequest{1, 45, 0, 0, 0, 0, {}}, 220) == SubmitResult::Accepted;
		check(keepalive && q.last(45) == "0", "slot, capture: a keepalive behind it is answered at once: " + q.last(45));
		check(q.worker.busy() && q.worker.last_index() == 2, "slot, capture: nothing was stepped whole");
		q.settle();
		check(!q.worker.checkpoint_active(*id) && q.worker.base_index() == 1, "slot, capture: the checkpoint completes: base " + std::to_string(q.worker.base_index()));
		check(q.last(44) == "3" && q.worker.last_index() == 3 && q.worker.committed() == 2 && q.answered[43].size() == 1,
			"slot, capture: the flight steps whole and teaches commit 2, the resend it replaced never: " + q.last(44) + ", committed " + std::to_string(q.worker.committed()));
		// Compacted (base 1): a keepalive's `previous` 0 lies below the base. It is refused with the
		// base at once and done, in front of a held flight or behind one.
		q.hold = true;
		check(q.submit(2, AppendRequest{1, 46, 3, 1, 2, 0, {entry(4, "d")}}, 300) == SubmitResult::Accepted, "slot, compacted: entry 4 is stepped");
		q.turn();
		check(q.job && q.worker.base_index() == 1, "slot, compacted: an operation is outstanding (entry 4's persist, or maintenance with 4 held), base 1");
		check(q.submit(2, AppendRequest{1, 47, 0, 0, 0, 0, {}}, 310) == SubmitResult::Accepted && q.last(47) == "a refusal" && q.answered[47].back().compacted,
			"slot, compacted: a keepalive is refused with the base at once and done: " + q.last(47));
		check(q.submit(2, AppendRequest{1, 48, 3, 1, 2, 0, {entry(4, "d")}}, 320) == SubmitResult::Accepted && q.last(48) == "3", "slot, compacted: a resend of 4 is answered 3 and held: " + q.last(48));
		check(q.submit(2, AppendRequest{1, 49, 0, 0, 0, 0, {}}, 330) == SubmitResult::Accepted && q.last(49) == "a refusal", "slot, compacted: a keepalive behind it is refused at once: " + q.last(49));
		q.settle();
		check(q.last(48) == "4" && q.worker.last_index() == 4, "slot, compacted: the held resend steps whole, the keepalive done in front of it: " + q.last(48));
	}
	{
		// A follower's reads while its Worker waits on its own storage: the leader's answers need no
		// storage and are stepped whole at once, passing a held append; one of a later term is not.
		SlotNode r("lease-slot-reads", 16, lease);
		check(r.submit(2, AppendRequest{1, 41, 0, 0, 1, 0, {entry(1, "a")}}, 100) == SubmitResult::Accepted, "slot, reads: entry 1 and commit 1 are taken");
		r.settle();
		check(r.worker.committed() == 1 && r.worker.applied_index() == 1, "slot, reads: entry 1 is committed and applied");
		// Each retried while the Worker waits (maintenance due), as a host's readers do.
		for (RequestId read : {RequestId{7}, RequestId{8}}) {
			for (unsigned t = 0; t < 64 && r.worker.try_submit(Read{read}) != SubmitResult::Accepted; ++t) { r.turn(); }
		}
		r.drain();
		check(r.read_requests.size() == 2, "slot, reads: both go to the leader: " + std::to_string(r.read_requests.size()));
		if (r.read_requests.size() != 2) { return; }
		r.hold = true;
		for (unsigned t = 0; t < 64 && !(r.job && !r.worker.busy()); ++t) { r.turn(); }
		check(r.job && !r.worker.busy(), "slot, reads: a maintenance operation is outstanding, the Core idle");
		check(r.submit(2, AppendRequest{1, 51, 1, 1, 1, 0, {entry(2, "b")}}, 210) == SubmitResult::Accepted && r.last(51) == "1", "slot, reads: an append adding 2 is answered 1 and held: " + r.last(51));
		const auto& seven = r.read_requests[0];
		check(r.submit(2, ReadIndexResponse{1, seven.start, seven.token, ReadIndexReply::Ready, 1}, 220) == SubmitResult::Accepted && r.ready.count(7) && r.ready[7] == 1,
			"slot, reads: the leader's Ready for 7 is stepped whole at once: 7 ready at 1, applied");
		const auto& eight = r.read_requests[1];
		check(r.submit(2, ReadIndexResponse{1, eight.start, eight.token, ReadIndexReply::NotLeader, 0}, 230) == SubmitResult::Accepted && r.rejected.count(8) && r.rejected[8] == RejectReason::NotLeader,
			"slot, reads: its NotLeader for 8 is stepped whole at once: 8 rejected");
		check(r.worker.last_index() == 1 && r.answered[51].size() == 1, "slot, reads: the held append is still held");
		r.hold = false;
		for (unsigned t = 0; t < 200 && r.last(51) != "2"; ++t) { r.turn(); }
		check(r.last(51) == "2" && r.worker.last_index() == 2, "slot, reads: once the operation ends the held append steps whole: " + r.last(51));
		r.settle(); r.hold = true;
		for (unsigned t = 0; t < 64 && !(r.job && !r.worker.busy()); ++t) { r.turn(); }
		check(r.submit(2, AppendRequest{1, 52, 2, 1, 1, 0, {entry(3, "c")}}, 300) == SubmitResult::Accepted && r.last(52) == "2", "slot, reads: an append adding 3 is held: " + r.last(52));
		check(r.submit(2, ReadIndexResponse{2, eight.start, eight.token, ReadIndexReply::NotLeader, 0}, 310) == SubmitResult::Accepted && r.worker.term() == 1,
			"slot, reads: an answer of a later term, whose step persists the term, is not done: it takes the held append's place");
		r.settle();
		check(r.worker.term() == 2 && r.worker.last_index() == 2 && r.answered[52].size() == 1,
			"slot, reads: stepped whole it raises the term to 2; the append it replaced never steps: term " + std::to_string(r.worker.term()) + ", last " + std::to_string(r.worker.last_index()));
	}
	{
		// A leader's own checkpoint: from its application's seal to its capture a cutover is owed with
		// the Core idle, and a maintenance operation (a reclaim) is out. It sends each peer a keepalive
		// each heartbeat, drives nothing else, and holds its lease.
		SlotNode c("lease-slot-cutover", 16, lease);
		c.respond = true;
		for (unsigned t = 0; t < 800 && (c.worker.role() != Role::Leader || c.worker.applied_index() < 1); ++t) { c.now += 5; c.turn(); }
		check(c.worker.role() == Role::Leader && c.worker.applied_index() >= 1, "slot, cutover: 1 leads with its term's entry applied");
		for (unsigned t = 0; t < 40; ++t) { c.now += 5; c.turn(); }
		const Index through = c.worker.applied_index();
		auto id = c.worker.reserve_checkpoint(16);
		check(bool(id), "slot, cutover: the leader reserves a checkpoint");
		if (!id) { return; }
		c.worker.attach_capture(*id, {9004, through, *c.worker.term_at(through), c.worker.epoch()}); c.worker.offer_application_chunk(*id, "image", true);
		unsigned artifacts = 0; std::shared_ptr<kronuz::journal::IOOperation> seen;
		c.hold_if = [&](const std::shared_ptr<kronuz::journal::IOOperation>& job) {
			if (job != seen && std::dynamic_pointer_cast<kronuz::journal::StoreArtifactOperation>(job)) { ++artifacts; }
			seen = job;
			return artifacts >= 3 && std::dynamic_pointer_cast<kronuz::journal::StoreReclaim>(job) != nullptr;  // past the seal
		};
		for (unsigned t = 0; t < 200 && !(c.job && c.hold_if(c.job)); ++t) { c.now += 1; c.turn(); }
		check(c.job && c.hold_if(c.job) && !c.worker.busy() && c.worker.base_index() == 0 && c.worker.checkpoint_active(*id),
			"slot, cutover: the application is sealed, a reclaim is out, the capture not taken, the Core idle: artifacts " + std::to_string(artifacts));
		const std::size_t from = c.sent.size(); std::size_t lapsed = 0, entries = 0;
		for (unsigned t = 0; t < 40; ++t) { c.now += 5; c.turn(); lapsed += c.worker.lease_until(c.worker.applied_index()) <= c.now; }
		std::map<NodeId, std::size_t> appends;
		for (std::size_t k = from; k < c.sent.size(); ++k) { ++appends[c.sent[k].first]; entries += c.sent[k].second.entries.size(); }
		check(c.job && c.hold_if(c.job) && appends[2] >= 9 && appends[3] >= 9 && entries == 0,
			"slot, cutover: it sends each peer a keepalive each heartbeat while the reclaim is out: " + std::to_string(appends[2]) + ", " + std::to_string(appends[3]));
		check(lapsed == 0, "slot, cutover: it holds its lease throughout: " + std::to_string(lapsed) + " turns without");
		c.hold_if = nullptr; c.settle();
		check(!c.worker.checkpoint_active(*id) && c.worker.base_index() == through, "slot, cutover: the capture follows and the checkpoint completes: base " + std::to_string(c.worker.base_index()));
	}
	{
		// A leader's checkpoint preparing, its operations one per turn: answers held while the leader
		// persisted step at its first turn that can step a frame, before the next preparation
		// operation, not after the checkpoint's last.
		SlotNode g("lease-slot-preparation", 1048576, lease);
		g.respond = true;
		for (unsigned t = 0; t < 400 && (g.worker.role() != Role::Leader || g.worker.applied_index() < 1); ++t) { g.now += 5; g.turn(); }
		check(g.worker.role() == Role::Leader && g.worker.applied_index() >= 1, "slot, preparation: 1 leads with its term's entry applied");
		for (unsigned t = 0; t < 40; ++t) { g.now += 5; g.turn(); }
		g.respond_entries = false; g.sent.clear(); g.now += 5;
		check(g.worker.try_submit(Propose{1, "x"}) == SubmitResult::Accepted, "slot, preparation: x is proposed");
		const auto flight = [&](NodeId peer, Index last) -> std::optional<AppendRequest> {
			for (const auto& [to, r] : g.sent) { if (to == peer && !r.entries.empty() && r.entries.back().index == last) { return r; } }
			return std::nullopt;
		};
		Index x = 0;
		for (unsigned t = 0; t < 20 && !(x && flight(2, x) && flight(3, x)); ++t) { g.turn(); x = g.worker.last_index(); }
		const auto f2 = flight(2, x), f3 = flight(3, x);
		check(f2 && f3, "slot, preparation: x persists and its flights go to 2 and 3");
		if (!f2 || !f3) { return; }
		g.hold = true;
		check(g.worker.try_submit(Propose{2, "y"}) == SubmitResult::Accepted, "slot, preparation: y is proposed");
		for (unsigned t = 0; t < 4 && !g.job; ++t) { g.turn(); }
		check(g.worker.busy() && g.job && g.worker.last_index() == x + 1, "slot, preparation: y persists while x's flights are out");
		const auto answer = [&](NodeId from, const AppendRequest& r) {
			return g.submit(from, AppendResponse{r.term, r.rpc, true, x, x + 1, r.read_probe, std::nullopt, r.start}, g.now);
		};
		check(answer(2, *f2) == SubmitResult::Accepted && answer(3, *f3) == SubmitResult::Accepted && g.worker.committed() < x,
			"slot, preparation: both answers completing x's flights are held, x not committed");
		const Index through = g.worker.applied_index();
		auto id = g.worker.reserve_checkpoint(16);
		check(bool(id), "slot, preparation: the leader reserves a checkpoint");
		if (!id) { return; }
		g.worker.attach_capture(*id, {9005, through, *g.worker.term_at(through), g.worker.epoch()}); g.worker.offer_application_chunk(*id, "image", true);
		// The commit index when each checkpoint operation is issued.
		std::vector<Index> commits; std::shared_ptr<kronuz::journal::IOOperation> seen;
		g.hold_if = [&](const std::shared_ptr<kronuz::journal::IOOperation>& job) {
			if (job != seen && std::dynamic_pointer_cast<kronuz::journal::StoreArtifactOperation>(job)) { commits.push_back(g.worker.committed()); }
			seen = job; return false;
		};
		g.hold = false; g.respond_entries = true;
		for (unsigned t = 0; t < 40 && commits.size() < 2; ++t) { g.now += 1; g.turn(); }
		check(commits.size() == 2 && commits[1] >= x, "slot, preparation: y persists, then the held answers step and x commits before the checkpoint's second operation: commit " +
			(commits.empty() ? std::string("none") : std::to_string(commits.front())) + " at its first, " + (commits.size() < 2 ? std::string("none") : std::to_string(commits[1])) + " at its second, x " + std::to_string(x));
		g.hold_if = nullptr;
		for (unsigned t = 0; t < 200 && (g.worker.checkpoint_active(*id) || g.worker.committed() <= x); ++t) { g.now += 5; g.turn(); }
		check(!g.worker.checkpoint_active(*id) && g.worker.base_index() == through && g.worker.committed() >= x + 1,
			"slot, preparation: the checkpoint completes and y commits: base " + std::to_string(g.worker.base_index()) + ", committed " + std::to_string(g.worker.committed()));
	}
}

// D15 without leases: a follower's chain held while a checkpoint's capture holds the Core waits
// for the capture to be durable; each turn until then moves the checkpoint, none steps the chain
// only to hold it again (docs/mechanisms/read-lease.md, "How long a frame stays held").
void held_chain_capture() {
	const auto entry = [](Index i, const char* p) { return Entry{i, 1, EntryKind::Command, p}; };
	SlotNode p("held-chain-capture", 1048576, Timing{}, 1048576);
	check(p.submit(2, AppendRequest{1, 41, 0, 0, 1, 0, {entry(1, "a")}}, 100) == SubmitResult::Accepted, "held chain, capture: entry 1 and commit 1 are taken");
	p.settle();
	check(!p.worker.busy() && p.worker.applied_index() == 1, "held chain, capture: entry 1 is durable and applied");
	auto id = p.worker.reserve_checkpoint(16);
	check(bool(id), "held chain, capture: a checkpoint through 1 reserves its replacement");
	if (!id) { return; }
	p.worker.attach_capture(*id, {9006, 1, 1, p.worker.epoch()}); p.worker.offer_application_chunk(*id, "image", true);
	for (unsigned t = 0; t < 64 && !p.worker.busy(); ++t) { p.turn(); }
	check(p.worker.busy() && p.worker.checkpoint_active(*id), "held chain, capture: the capture holds the Core");
	check(p.submit(2, AppendRequest{1, 42, 1, 1, 1, 0, {entry(2, "b")}}, 200) == SubmitResult::Accepted && p.last(42) == "none" && p.worker.last_index() == 1,
		"held chain, capture: entry 2 is held unanswered: " + p.last(42));
	// A turn that reports work left (Idle, runnable) while the chain is held and the Core busy stepped nothing.
	unsigned spins = 0, turns = 0;
	for (; turns < 200 && (p.worker.checkpoint_active(*id) || p.last(42) == "none"); ++turns) {
		const bool held = p.last(42) == "none" && p.worker.busy();
		if (p.turn() == TurnResult::Idle && p.worker.runnable() && held) { ++spins; }
	}
	check(spins == 0 && !p.worker.checkpoint_active(*id) && p.worker.base_index() == 1 && p.last(42) == "2" && p.worker.last_index() == 2,
		"held chain, capture: the checkpoint completes, then entry 2 steps and is answered 2, no turn spinning: " + std::to_string(spins) + " of " + std::to_string(turns) +
		" turns spun, base " + std::to_string(p.worker.base_index()) + ", answer " + p.last(42));
}

// Read leases during an install: the Core installs, so a frame has no lease part. A leader's append
// is held unanswered, each later frame takes its place, and the held one steps whole once the image is
// active, at turns ticking below its receipt: the vote guard runs from its receipt
// (docs/mechanisms/read-lease.md).
void lease_install() {
	const Timing lease{20, 40, 100, 200, 60000, false, 10000};
	SnapshotFixture fixture("lease-install", SnapshotLimits{7, 100000}, SnapshotFixture::quota(), true, false, lease);
	auto& worker = fixture.worker;
	auto id = worker.reserve_snapshot(fixture.context("image"));
	check(bool(id), "install: the image is reserved");
	if (!id) { return; }
	validate_incoming(fixture, *id, "image");
	check(worker.request_install(*id) == SubmitResult::Accepted, "install: the install is requested");
	std::optional<SnapshotActivation> activation;
	for (unsigned turn = 0; turn < 200 && !activation && !worker.fenced(); ++turn) { worker.run_one({0, 100}); activation = worker.snapshot_activation(); }
	check(activation && worker.busy() && worker.base_index() == 1 && worker.role() == Role::Follower && worker.leader() == 2, "install: the image is published, the Core busy until its activation");
	if (!activation) { return; }
	std::map<Token, std::vector<AppendResponse>> answered;
	std::optional<bool> granted;
	const auto drain = [&] {
		for (const auto& action : worker.take_actions()) {
			if (auto range = std::get_if<Committed>(&action)) { worker.applied({range->entries.back().index}); }
			auto send = std::get_if<Send>(&action);
			if (!send) { continue; }
			if (auto r = std::get_if<AppendResponse>(&send->message)) { answered[r->rpc].push_back(*r); }
			if (auto r = std::get_if<PreVoteResponse>(&send->message)) { granted = r->granted; }
		}
	};
	const auto submit = [&](NodeId from, Message message, std::uint64_t at) {
		Event event = Receive{from, std::move(message), {}, at};
		const auto result = worker.try_submit_retained(event); drain(); return result;
	};
	drain();
	const Entry x{2, 1, EntryKind::Command, "x"};
	check(submit(2, AppendRequest{1, 60, 1, 1, 1, 0, {x}}, 1000) == SubmitResult::Accepted && answered[60].empty(), "install: a leader's append is held unanswered");
	check(submit(2, AppendRequest{1, 61, 1, 1, 1, 0, {}}, 1010) == SubmitResult::Accepted && answered[61].empty(), "install: a later append of its term takes its place, unanswered");
	check(submit(2, TimeoutNow{1, 1, 9}, 1015) == SubmitResult::Accepted, "install: a TimeoutNow takes its place");
	check(submit(2, AppendRequest{1, 62, 1, 1, 1, 0, {x}}, 1020) == SubmitResult::Accepted && answered[62].empty(), "install: and the next append takes the TimeoutNow's");
	fixture.application_state = "image";
	check(worker.snapshot_activated(*id, activation->token) == ValidationAck::Accepted, "install: the image is activated");
	// Every turn from here ticks at 1000, below the held append's receipt (1020): a host reads its
	// clock, then admits frames stamped later.
	for (unsigned turn = 0; turn < 20 && (answered[62].empty() || !answered[62].back().success || answered[62].back().matched < 2); ++turn) { worker.run_one({1000, 100}); drain(); }
	check(!worker.busy() && worker.last_index() == 2 && !answered[62].empty() && answered[62].back().success && answered[62].back().matched == 2 && answered[60].empty() && answered[61].empty(),
		"install: once the image is active the held append steps whole, the ones it replaced never: last " + std::to_string(worker.last_index()));
	check(worker.role() == Role::Follower && worker.term() == 1, "install: the TimeoutNow it replaced never steps: no campaign, term " + std::to_string(worker.term()));
	// Its receipt (1020) is the leader's last contact: E (100) from it the guard opens.
	check(submit(3, PreVoteRequest{2, 5, 1}, 1119) == SubmitResult::Accepted, "install: a pre-vote at 1119 is stepped");
	for (unsigned turn = 0; turn < 4 && !granted; ++turn) { worker.run_one({1119, 100}); drain(); }
	check(granted && !*granted, "install: the guard runs from the held append's receipt: a pre-vote at 1119 is refused");
	granted.reset();
	check(submit(3, PreVoteRequest{2, 5, 1}, 1120) == SubmitResult::Accepted, "install: a pre-vote at 1120 is stepped");
	for (unsigned turn = 0; turn < 4 && !granted; ++turn) { worker.run_one({1120, 100}); drain(); }
	check(granted && *granted, "install: and at 1120, E after it, granted");
}

int main(int argc, char** argv) {
	try {
		if (argc == 2 && std::string_view(argv[1]) == "--lease-cover") { lease_cover(); std::cout << checks << " lease-cover checks, " << failures << " failures\n"; return failures ? 1 : 0; }
		if (argc == 2 && std::string_view(argv[1]) == "--lease-slot") { lease_slot(); std::cout << checks << " lease-slot checks, " << failures << " failures\n"; return failures ? 1 : 0; }
		if (argc == 2 && std::string_view(argv[1]) == "--lease-install") { lease_install(); std::cout << checks << " lease-install checks, " << failures << " failures\n"; return failures ? 1 : 0; }
		if (argc == 2 && std::string_view(argv[1]) == "--lease-held") { follower_batch_lease_guard(false); follower_batch_lease_guard(true); held_chain_capture(); std::cout << checks << " lease-held checks, " << failures << " failures\n"; return failures ? 1 : 0; }
		if (argc == 2 && std::string_view(argv[1]) == "--committed-membership") { committed_membership_install(); std::cout << checks << " committed membership checks, " << failures << " failures\n"; return failures ? 1 : 0; }
		if (argc == 2 && std::string_view(argv[1]) == "--continuation-pack") { continuation_pack_size(); std::cout << checks << " continuation pack checks, " << failures << " failures\n"; return failures ? 1 : 0; }
		if (argc == 2 && std::string_view(argv[1]) == "--turn-room") { batch_turn_room(); std::cout << checks << " turn room checks, " << failures << " failures\n"; return failures ? 1 : 0; }
		if (argc == 2 && std::string_view(argv[1]) == "--retained-regressions") { founding_and_join_records(); retained_checkpoint_funding(); std::cout << checks << " retained Worker checks, " << failures << " failures\n"; return failures ? 1 : 0; }
		if (argc == 2 && std::string_view(argv[1]) == "--terminal-regressions") { terminal_original_settlement(); terminal_checkpoint_originals(); terminal_output_and_dispatch_failure(); terminal_snapshot_readback(); terminal_published_activation(); terminal_reclamation_original(); std::cout << checks << " terminal checks, " << failures << " failures\n"; return failures ? 1 : 0; }
		terminal_original_settlement(); terminal_checkpoint_originals(); terminal_output_and_dispatch_failure(); terminal_snapshot_readback(); terminal_published_activation(); terminal_reclamation_original(); founding_and_join_records(); retained_checkpoint_funding(); snapshot_senders(); worker_rejoin_by_install();
		if (argc == 2 && std::string_view(argv[1]) == "--retained-admission-benchmark") { admission_benchmark = true; real_worker(); return failures ? 1 : 0; }
		if (argc == 2 && std::string_view(argv[1]) == "--install-position") { install_position(false); install_position(true); std::cout << checks << " install-position checks, " << failures << " failures\n"; return failures ? 1 : 0; }
		if (argc == 2 && std::string_view(argv[1]) == "--verify-progress") { source_verification_progress(false); source_verification_progress(true); std::cout << checks << " verify-progress checks, " << failures << " failures\n"; return failures ? 1 : 0; }
		if (argc == 2 && std::string_view(argv[1]) == "--source-regressions") { owned_snapshot_sources(); std::cout << checks << " source checks, " << failures << " failures\n"; return failures ? 1 : 0; }
		if (argc == 2 && std::string_view(argv[1]) == "--completion-regressions") { completion_appends(); completion_storage(); completion_channel_cancellation(); completion_snapshot_readback(); retired_completion_worker(); for (unsigned mode : {0u, 1u, 3u}) { binary_transfer_integration(65553, mode, false, true); } std::cout << checks << " completion checks, " << failures << " failures\n"; return failures ? 1 : 0; }
		if (argc == 2 && std::string_view(argv[1]) == "--review-regressions") { channel_dispatch_and_unstarted_result(); binary_transfer_integration(65553); binary_transfer_integration(65553, 5); owned_snapshot_sources(); std::cout << checks << " review checks, " << failures << " failures\n"; return failures ? 1 : 0; }
		if (argc == 2 && std::string_view(argv[1]) == "--transfer-benchmark") { std::ofstream(std::filesystem::current_path() / ".scratch" / "snapshot-transfer-benchmark.csv") << "image_bytes,wall_s,cpu_s,wire_bytes,retained_frame_bytes,payload_buffer_capacity,process_maxrss_native,sender_payload_reads,receiver_payload_reads\n"; binary_transfer_integration(1048576, 0, true); binary_transfer_integration(67108864, 0, true); std::cout << checks << " benchmark checks, " << failures << " failures\n"; return failures ? 1 : 0; }
		batch_turn_room(); follower_batching(); follower_batch_lease_guard(false); follower_batch_lease_guard(true); held_chain_capture(); lease_cover(); lease_slot(); lease_install();
		completion_appends(); completion_storage(); completion_channel_cancellation(); completion_snapshot_readback(); retired_completion_worker(); for (unsigned mode : {0u, 1u, 3u}) { binary_transfer_integration(65553, mode, false, true); } checkpoint_format_recovery(); legacy_source_export_rejection(); binary_channel_validation(); hostile_transfer_frames(); receiving_protocol(); worker_api_guards(); continuation_pack_size(); channel_dispatch_and_unstarted_result(); binary_transfer_codec(); for (std::size_t length : {std::size_t{0}, std::size_t{9}, std::size_t{65553}, std::size_t{1048576}}) { binary_transfer_integration(length); }
		for (unsigned mode : {1u, 2u, 3u, 5u}) { binary_transfer_integration(65553, mode); }
		windowed_snapshot_transfer();
		owned_snapshot_sources(); snapshot_reception_and_validation(); snapshot_policy_and_rejection(); snapshot_cancellation_phases(); snapshot_read_faults(); snapshot_restart_cleanup(); snapshot_protocol_progress(); snapshot_installation(); snapshot_rejection_branches(); snapshot_old_application(); snapshot_install_reopening(); committed_membership_install(); snapshot_install_admission(); snapshot_publication_faults(); maintenance_preserves_protocol_timers(); real_worker(); partial_control_pack(); failures_and_multi_action_output(); interrupted_initialization(); checkpoint_crash_and_progress(); preparation_preserves_protocol_timers(); checkpoint_cancellation_and_completion(); checkpoint_faults(); worker_repair(); } catch (const std::exception& error) { check(false, error.what()); }
	std::cout << checks << " worker checks, " << failures << " failures\n"; return failures ? 1 : 0;
}
