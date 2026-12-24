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

#pragma once

#include "core.h"
#include "admission.h"
#include "checkpoint.h"
#include "checkpoint_encoder.h"
#include "snapshot.h"
#include "journal/store.h"

namespace kronuz::consensus {

// A shared group's close: its table record committed when the close returns, or staged on the
// host until Host::commit_closes (journal's docs/mechanisms/clean-close.md).
using Close = kronuz::journal::Close;

enum class SubmitResult { Accepted, Busy, Pressure, Fenced };
enum class TurnResult { Idle, Blocked, Pressure, Inventory, Stored, Completed, Maintenance, Fenced, IOPending };
// follower_batch_*: while a batch persists, a follower holds the group's next Append
// requests up to these bounds and steps them as one Receive (Track C, D15); 0 holds none.
struct WorkerLimits {
	std::size_t foreground_burst = 16, scan_entries = 128; bool async_appends = false, async_storage = false;
	std::size_t follower_batch_bytes = 0, follower_batch_entries = 0;
	RetainedStatePolicy retained{};
	Flow flow{};  // every Core's replication flow (pipeline depth, window, frame cap)
};
// epoch: Worker::epoch() when the application state was captured; a repair since then makes
// the capture stale, and the core rejects it.
struct CaptureMetadata { RequestId request; Index through; Term term; std::uint64_t epoch = 0; };
// window: 64 KiB chunks a source reads ahead and a channel keeps in flight (Track C, D18).
struct SnapshotLimits { std::uint32_t application_format; std::uint64_t application_bytes; std::uint32_t window = 1; };
// A checkpoint whose peak, its bundle bound plus its application cap, exceeds the replacement
// pool: no release ever funds it, so reserving it fails at once instead of waiting.
struct checkpoint_exceeds_pool : std::length_error {
	checkpoint_exceeds_pool() : std::length_error("the checkpoint's peak exceeds the replacement pool") {}
};
struct SnapshotContext { NodeId authenticated_peer; Term leader_term; RequestId request; Token transfer; SnapshotDescriptor descriptor; };
enum class ValidationAck { Accepted, Stale, NotReady, Fenced };
enum class SnapshotReason { Canceled, InvalidImage, InvalidApplication, Rejected, Installed };
enum class CancelResult { Canceled, TooLate, Stale, Pending };
class Worker;
class CheckpointId {
public:
	CheckpointId(const CheckpointId&) = default;
	CheckpointId& operator=(const CheckpointId&) = default;
private:
	friend class Worker;
	CheckpointId(std::shared_ptr<char> owner, Token token) : owner_(std::move(owner)), token_(token) {}
	std::shared_ptr<char> owner_;
	Token token_;
};
class SnapshotId {
public:
	SnapshotId(const SnapshotId&) = default;
	SnapshotId& operator=(const SnapshotId&) = default;
	bool operator==(const SnapshotId&) const = default;
private:
	friend class Worker;
	SnapshotId(std::shared_ptr<char> owner, Token token) : owner_(std::move(owner)), token_(token) {}
	std::shared_ptr<char> owner_;
	Token token_;
};
class SourceId {
public:
	SourceId(const SourceId&) = default;
	SourceId& operator=(const SourceId&) = default;
	bool operator==(const SourceId&) const = default;
private:
	friend class Worker;
	SourceId(std::shared_ptr<char> owner, Token token) : owner_(std::move(owner)), token_(token) {}
	std::shared_ptr<char> owner_; Token token_;
};
struct SourceInfo { SourceId source; NodeId peer; SnapshotKey key; SnapshotDescriptor descriptor; };
struct SourceChunk { SourceId source; Token chunk; std::uint64_t offset; std::span<const char> bytes; bool final; };
struct SnapshotOffer { SubmitResult result; std::uint64_t next_offset; };
struct ValidationView { SnapshotId snapshot; Token chunk; std::uint64_t offset; std::span<const char> bytes; bool verified_eof; };
struct SnapshotResult { SnapshotId snapshot; SnapshotContext context; SnapshotReason reason; std::optional<InstallRejectReason> rejection{}; std::optional<Term> receiver_term{}; };
struct SnapshotActivation { SnapshotId snapshot; Token token; SnapshotDescriptor descriptor; };

// One owning executor. Borrowed IO outlives this worker; owned IO remains
// retained by accepted operations. Backend use is exclusive to this worker.
// There is no input queue; retryable work remains with the caller.
class Worker {
public:
	Worker(kronuz::journal::IO& io, FixedConfiguration configuration, kronuz::journal::AdmissionLimits admission,
		Limits limits = {}, Timing timing = {}, WorkerLimits scheduling = {}, std::optional<SnapshotLimits> snapshots = {})
		: configuration_(std::move(configuration)), limits_(limits), timing_(timing), scheduling_(scheduling),
		snapshot_limits_(snapshots), store_(io, admission, batch_limit(configuration_, limits, scheduling), artifact_limit(snapshots)) {
		if (scheduling_.async_appends || scheduling_.async_storage) { throw std::invalid_argument("completion storage requires owned worker IO"); }
		validate_configuration(admission);
	}
	Worker(std::shared_ptr<kronuz::journal::IO> io, FixedConfiguration configuration, kronuz::journal::AdmissionLimits admission,
		Limits limits = {}, Timing timing = {}, WorkerLimits scheduling = {}, std::optional<SnapshotLimits> snapshots = {})
		: configuration_(std::move(configuration)), limits_(limits), timing_(timing), scheduling_(scheduling),
		snapshot_limits_(snapshots), store_(std::move(io), admission, batch_limit(configuration_, limits, scheduling), artifact_limit(snapshots)) {
		if (scheduling_.async_storage) { scheduling_.async_appends = true; }
		validate_configuration(admission);
	}
	// D11: the group is one of a journal host's (journal/host.h): its batches and checkpoint
	// records go to its loop's turn log, so its appends and publications are asynchronous and
	// complete at turn barriers; its artifacts are its own names in the host's directory.
	Worker(kronuz::journal::Host& host, std::uint64_t group, FixedConfiguration configuration,
		kronuz::journal::AdmissionLimits admission, Limits limits = {}, Timing timing = {}, WorkerLimits scheduling = {}, std::optional<SnapshotLimits> snapshots = {})
		: configuration_(std::move(configuration)), limits_(limits), timing_(timing), scheduling_(scheduling),
		snapshot_limits_(snapshots), store_(host, group, admission, batch_limit(configuration_, limits, scheduling), artifact_limit(snapshots)) {
		scheduling_.async_appends = scheduling_.async_storage = true;
		validate_configuration(admission);
		validate_turn_room(host.driver_of(group).log().options());
	}
	Worker(const Worker&) = delete;
	Worker& operator=(const Worker&) = delete;
	// The pack the control pool must fund (AdmissionLimits::control_pool): a campaigning Tick's
	// appends (ballot, NoOp, commit), each at journal's append footprint, whose manifest bound is
	// an owned manifest's (journal's docs/mechanisms/clean-close.md), and at least the logical
	// bytes of an append carrying rpc_entries.
	static kronuz::journal::StorageResources continuation_pack(const Limits& limits, const RetainedStatePolicy& retained) {
		auto tick = plan_event(Tick{}, false, limits, retained);
		kronuz::journal::StorageResources pack{};
		for (std::size_t i = 0; i < tick.count; ++i) { pack = kronuz::journal::detail::resources_add(pack, kronuz::journal::Journal::append_footprint(tick.appends[i].encoded_bytes).peak); }
		auto rpc = kronuz::journal::Journal::append_footprint(storage_batch_size(true, true, limits.rpc_entries)).peak;
		pack.logical_bytes = std::max(pack.logical_bytes, rpc.logical_bytes);
		return pack;
	}
	// Before create or recover: the founding membership's roles (D9), when a founding member
	// is not a voter. A configuration with no voters is a joiner (D5).
	void found(Membership founding) {
		unopened();
		validate_membership(founding, limits_);
		std::set<NodeId> voting, voters(configuration_.voters.begin(), configuration_.voters.end());
		for (const auto& x : founding.members) {
			if (x.node != x.incarnation || x.role == MemberRole::Learner) { throw std::invalid_argument("founding membership member"); }
			voting.insert(x.incarnation);
		}
		if (voting != voters || founding.leaving) { throw std::invalid_argument("founding membership does not match the voters"); }
		// A group's limits stay within its node's (R16).
		if (founding.limits && !within(*founding.limits, limits_)) { throw std::invalid_argument("founding limits above the node's"); }
		founding_ = std::make_unique<Membership>(std::move(founding));
	}
	void create(kronuz::journal::Identity identity) {
		unopened();
		try {
			store_.create(identity); store_.inventory_step(scheduling_.scan_entries);
			// A new directory has only the bounded bootstrap names; a tiny
			// configured scan budget can require several startup slices.
			initialization_ = initial_record();
			open_core(initial_state());
		} catch (const std::exception& error) { fail(error.what()); throw; }
	}
	// Founds the group from a capture (docs/DRIVER.md, Create from a capture): its first record is
	// the checkpoint of the capture's chunks, published at storage sequence 1 with base (through,
	// the capture's term) and hard state {term, no vote, commit through}, epoch 0. The chunks go
	// through offer_application_chunk once capture_checkpoint() names the checkpoint; the Worker
	// is ready once that record is durable. Refusals change nothing on disk.
	void create_from_capture(kronuz::journal::Identity identity, CaptureMetadata capture, Term term) {
		unopened();
		if (!store_.shared()) { throw std::logic_error("only a host's group is founded from a capture"); }
		if (configuration_.voters.empty()) { throw std::invalid_argument("a joiner is not founded from a capture"); }
		if (!capture.through || !capture.term) { throw std::invalid_argument("invalid capture boundary"); }
		if (term < capture.term) { throw std::invalid_argument("the founding term is below the capture's"); }
		auto founding = std::make_unique<CaptureFounding>(CaptureFounding{capture, initial_state()});
		auto& state = founding->state;
		state.base_index = state.applied_index = state.hard.commit_index = capture.through;
		state.base_term = capture.term; state.hard.term = term;
		Core validate(configuration_, state, limits_, timing_, scheduling_.flow, scheduling_.retained);
		try {
			store_.found(identity, capture_sequence); store_.inventory_step(scheduling_.scan_entries);
			from_capture_ = std::move(founding);
		} catch (const std::exception& error) { fail(error.what()); throw; }
	}
	// The founding checkpoint the capture's chunks go to, once reserved.
	std::optional<CheckpointId> capture_checkpoint() const {
		if (!from_capture_ || !checkpoint_ || fenced()) { return std::nullopt; }
		return CheckpointId(checkpoint_owner_, checkpoint_->token);
	}
	// Ends a founding before its publication starts: the Worker fences with `reason`, and the
	// Store's end, at close, releases the group absent (journal's group-lifetime.md, Founding).
	// False once the publication started, which finishes.
	bool abandon_capture(std::string reason) {
		if (!from_capture_ || fenced() || (checkpoint_ && publication_started(checkpoint_->phase))) { return false; }
		fail(std::move(reason)); return true;
	}
	template <class Restore> void recover(Restore restore_application) {
		unopened();
		try {
			Recovery recovery(configuration_, limits_, scheduling_.retained);
			// The batches after a closed record over the founding record (no checkpoint) wait
			// until the frontier names that record's hard state (docs/mechanisms/lazy-noop.md).
			std::vector<std::pair<std::uint64_t, std::string>> after_closed;
			bool started = false;  // a checkpoint restored, or the founding record replayed
			auto replay = [&](auto sequence, auto bytes) {
				if (!after_closed.empty() || (!started && sequence > 1)) { after_closed.emplace_back(sequence, std::string(bytes)); return; }
				if (sequence == 1) { options_founded_ = options_record(bytes); }
				started = true; recovery.replay(sequence, bytes);
			};
			auto restore = [&](const auto& selected, auto& bundle, auto dependencies) {
					started = true;
					if (dependencies.size() != 1 || selected.dependencies.size() != 1 || bundle.descriptor().length > checkpoint_detail::encoded_bound({scheduling_.retained.log_entries, scheduling_.retained.log_bytes})) {
						throw kronuz::journal::Corruption("invalid worker checkpoint dependencies or bundle bound");
					}
					std::string bytes(static_cast<std::size_t>(bundle.descriptor().length), '\0');
					for (std::size_t offset = 0; offset < bytes.size();) {
						auto count = std::min(bytes.size() - offset, std::size_t{65536});
						offset += bundle.read_at(offset, std::span<char>(bytes.data() + offset, count));
					}
					auto decoded = decode_checkpoint(bytes, configuration_, selected.base_sequence, selected.dependencies[0], limits_, scheduling_.retained);
					if (decoded.application_format && snapshot_limits_ && *decoded.application_format != snapshot_limits_->application_format) { throw kronuz::journal::Corruption("checkpoint application format conflicts with snapshot policy"); }
					published_ = Publication{{decoded.state.base_index, decoded.state.base_term}, decoded.application_format, selected.generation};
					recovery.restore(std::move(decoded.state), decoded.storage_sequence);
					// A closed record's hard state supersedes the ballot batches it forgot (lazy-noop.md).
					if (!selected.closed.empty()) { recovery.supersede(selected.sequence, decode_closed_hard(selected.closed, configuration_)); }
					restore_application(dependencies[0]); // Build unpublished application state.
				};
			// A closed group's hard state is judged before the shared Host reopens it (hello.md, Stored versions).
			auto admit = [&](const kronuz::journal::Frontier& at) { if (!at.closed.empty()) { (void)decode_closed_hard(at.closed, configuration_); } };
			auto frontier = store_.recover(replay, restore, admit);
			if (bare(frontier) && frontier.sequence == 0 && frontier.closed.empty()) {
				// Generic bootstrap is already durable; typed initialization may
				// have been queued when the previous process exited.
				initialization_ = initial_record();
				open_core(initial_state());
			} else {
				if (bare(frontier) && !frontier.closed.empty()) {
					// Closed over the options' own founding record (its configuration digest matches): it
					// is rebuilt from them, the record's hard state supersedes the batches through it,
					// and those after follow.
					const auto at = frontier.sequence - after_closed.size();
					if (started || at == 0) { throw kronuz::journal::Corruption("a closed record over a founding record the options do not give"); }
					const auto hard = decode_closed_hard(frontier.closed, configuration_);
					options_founded_ = true;
					recovery.replay(1, encode_initialization(configuration_));
					recovery.supersede(at, hard);
					for (const auto& [sequence, bytes] : after_closed) { recovery.replay(sequence, bytes); }
				} else if (!after_closed.empty()) { throw kronuz::journal::Corruption("storage sequence mismatch"); }
				log_sequence_ = recovery.log_sequence();
				open_core(recovery.finish(frontier.sequence));
			}
		} catch (const std::exception& error) { fail(error.what()); throw; }
	}
	bool ready() const noexcept { return !closing_ && core_ && initialization_.empty() && store_.accounting().has_value() && !fenced(); }
	// Close protocol interest, then reap accepted originals before invalidating
	// their backing capabilities. No new Store operation is started after close;
	// once drained, the Worker closes its shared Store (close_store).
	void close() noexcept { closing_ = true; }
	bool closing() const noexcept { return closing_; }
	// The mode close_store passes the Store's close: Close::now unless set; any time before then.
	void close_mode(Close mode) noexcept { close_deferred_ = mode == Close::deferred; }
	bool drained() const noexcept {
		return closing_ && !io_job_ && !maintenance_io_ && !persist_ && output_.empty() &&
			!checkpoint_ && !source_ && (!core_ || core_->retirement_drained());
	}
	bool fenced() const noexcept { return failed_ || store_.fenced(); }
	Role role() const noexcept { return core_ ? core_->role() : Role::Follower; }
	// The host's write-version knob, which the Core writes each Configuration entry under
	// (docs/mechanisms/hello.md); kept across the Core's reopens. Throws std::invalid_argument for
	// a version this build does not write.
	void write_version(std::uint32_t version) {
		check_write_version(version); write_version_ = version;
		if (core_) { core_->write_version(version); }
	}
	std::uint32_t write_version() const noexcept { return core_ ? core_->write_version() : write_version_; }
	bool busy() const noexcept { return core_ && core_->busy(); }
	bool noop_deferred() const noexcept { return core_ && core_->noop_deferred(); }
	Term term() const noexcept { return core_ ? core_->term() : 0; }
	// The latest membership (the newest Configuration entry, committed or not) and the committed
	// one (the newest at or below the commit index); absent before the Core starts.
	std::optional<Membership> membership() const { return core_ ? std::optional<Membership>(core_->membership()) : std::nullopt; }
	std::optional<Membership> committed_membership() const { return core_ ? std::optional<Membership>(core_->committed_membership()) : std::nullopt; }
	std::optional<Membership> membership_at(Index index) const { return core_ ? std::optional<Membership>(core_->membership_at(index)) : std::nullopt; }
	Index committed() const noexcept { return core_ ? core_->committed() : 0; }
	Index applied_index() const noexcept { return core_ ? core_->applied() : 0; }
	std::size_t retained_log_bytes() const noexcept { return core_ ? core_->retained_log_bytes() : 0; }
	std::size_t retired_log_bytes() const noexcept { return core_ ? core_->retired_log_bytes() : 0; }
	std::size_t retired_log_entries() const noexcept { return core_ ? core_->retired_log_entries() : 0; }
	bool owns_io_operation(const std::shared_ptr<kronuz::journal::IOOperation>& operation) const noexcept { return operation && (operation == io_job_ || operation == maintenance_io_); }
	NodeId leader() const noexcept { return core_ ? core_->leader() : 0; }
	NodeId leader_node() const { return core_ ? core_->leader_node() : 0; }
	bool resting() const noexcept { return core_ && core_->resting(); }
	bool transferring() const noexcept { return core_ && core_->transferring(); }
	// The read lease covering `applied`, as Core time; 0 for none (Core::lease_until, read-lease.md).
	std::uint64_t lease_until(Index applied) const { return core_ && !fenced() ? core_->lease_until(applied) : 0; }
	Index last_index() const noexcept { return core_ ? core_->last_index() : 0; }
	// The index a witness may truncate its log through (Core::witness_bound).
	Index witness_bound() const noexcept { return core_ ? core_->witness_bound() : 0; }
	std::optional<Term> term_at(Index index) const { return core_ ? core_->term_at(index) : std::nullopt; }
	// The recovered log holds `boundary` (Core::retains_suffix): Driver::recover's gate.
	bool retains_suffix(LogBoundary boundary) const { return core_ && core_->retains_suffix(boundary); }
	// The closed state, when this replica can close now (Core::closed_state): open, not fenced.
	std::optional<ClosedState> closed_state() const { return core_ && !closing_ && !fenced() ? core_->closed_state() : std::nullopt; }
	// After create or recover, before Start: resumes the closed term when `closed` matches the
	// recovered state (Core::reopen); false for a stale one.
	bool reopen(const ClosedState& closed) {
		if (!core_) { throw std::logic_error("reopen before create or recover"); }
		return core_->reopen(closed);
	}
	// When the Core next needs a Tick (Core::next_deadline), as Tick::now; the maximum for none.
	std::uint64_t next_deadline() const {
		return core_ && !closing_ && !fenced() ? core_->next_deadline() : std::numeric_limits<std::uint64_t>::max();
	}
	// A shared store's append or publication waits for its turn's barrier, which no IO the host
	// runs completes: the host learns of it from the turn driver.
	bool awaiting_turn() const noexcept {
		if (!store_.shared()) { return false; }
		return (io_job_ && !io_job_->done()) || (maintenance_io_ && maintenance_kind_ == MaintenanceKind::Publish && !maintenance_io_->done());
	}
	// run_one has work beyond submitting a Tick: a record to persist, finished IO to take, a
	// completion to step, or maintenance that can run now. A driver steps the group again.
	bool runnable() const noexcept {
		if (closing_ || fenced() || !core_) { return false; }
		if (maintenance_io_ || io_job_) { return (maintenance_io_ && maintenance_io_->done()) || (io_job_ && io_job_->done()) || steps_application(); }
		return !store_.accounting() || !initialization_.empty() || maintenance_due() || persist_ || application_ || completion_ ||
			activation_completion_ || (timer_blocked_ && !cutover_debt_) || preparation_runnable() || source_runnable() || steps_held();
	}
	// Receives held now, one per sender (a batched run of one sender's appends counts once).
	std::size_t held() const noexcept { return held_.size(); }
	Index base_index() const noexcept { return core_ ? core_->base_index() : 0; }
	LogBoundary base_boundary() const noexcept { return core_ ? core_->base_boundary() : LogBoundary{}; }
	auto storage_frontier() const { return store_.frontier(); }
	auto accounting() const noexcept { return store_.accounting(); }
	SubmitResult try_submit(Event event) { return submit(std::move(event), false); }
	// Busy and Pressure retain the caller's event. Admitted execution may move
	// its payload, including a terminal Fenced result during that execution.
	// Existing by-value callers preserve their original contract.
	SubmitResult try_submit_retained(Event& event) { return submit_retained(event, false); }
	std::shared_ptr<kronuz::journal::IOOperation> take_io_operation() {
		if (io_dispatched_ || (!io_job_ && !maintenance_io_)) { return {}; }
		// A shared store's appends and publications complete through the turn driver.
		if (store_.shared() && (io_job_ || maintenance_kind_ == MaintenanceKind::Publish)) { return {}; }
		io_dispatched_ = true; return io_job_ ? std::static_pointer_cast<kronuz::journal::IOOperation>(io_job_) : maintenance_io_;
	}
	void storage_operation_failed(const std::shared_ptr<kronuz::journal::IOOperation>& operation, std::string reason) {
		if (!operation || (operation != io_job_ && operation != maintenance_io_) || failed_) { return; }
		// A failed driver closes admission without bulk-destroying protocol
		// payloads. In-flight originals remain owned until their actual reaping.
		close(); failed_ = true; store_.fence_storage(); terminal_ = Fenced{std::move(reason)};
		if (!operation->in_flight() && !operation->done()) {
			// No submitted original remains. The host must have stopped its
			// driver before reporting this local abandonment. Started mutations
			// retain conservative tainted accounting; this is not a completion.
			io_job_.reset(); maintenance_io_.reset(); io_persist_token_.reset(); io_dispatched_ = false;
		}
	}
	Actions take_actions() {
		if (closing_) { return {}; }
		Actions result = std::move(output_); output_.clear();
		for (const auto& action : result) {
			if (auto committed = std::get_if<Committed>(&action)) { delivered_ = committed->entries.back().index; }
		}
		if (result.empty() && terminal_) { result.emplace_back(std::move(*terminal_)); terminal_.reset(); }
		return result;
	}
	void applied(Applied completion) {
		if (closing_ || fenced() || !core_ || completion.through <= core_->applied()) { return; }
		if (application_ && application_->through == completion.through) { return; }
		if (completion.through != delivered_ || application_) { fail("invalid worker application completion"); return; }
		delivered_ = 0;
		if (core_->busy()) { ingest(core_->step(completion)); }
		else { application_ = completion; }
	}
	// The application epoch, which a repair advances; a capture records it (CaptureMetadata).
	std::uint64_t epoch() const noexcept { return core_ ? core_->epoch() : 0; }
	// The host fences the group: a handler of its actions failed partway.
	void fence(std::string reason) { if (!fenced()) { fail(std::move(reason)); } }
	void application_failed(Index through, std::string reason) {
		// A stale/duplicate report cannot fence unrelated application work.
		if (!closing_ && !fenced() && core_ && through != 0 && through == delivered_) { fail(std::move(reason)); }
	}
	std::optional<CheckpointId> reserve_checkpoint(std::uint64_t application_cap) {
		if (!kronuz::journal::detail::resources_fit(checkpoint_floor(application_cap), replacement_pool_)) { throw checkpoint_exceeds_pool(); }
		if (!ready() || checkpoint_ || snapshot_result_) { return std::nullopt; }
		if (next_checkpoint_ == std::numeric_limits<Token>::max()) { throw std::length_error("checkpoint identity exhausted"); }
		auto replacement = store_.reserve_replacement(application_cap, checkpoint_detail::maximum_size(limits_));
		if (!replacement) { return std::nullopt; }
		auto token = ++next_checkpoint_;
		try { checkpoint_ = std::make_unique<Checkpoint>(*replacement, token, application_cap, checkpoint_detail::maximum_size(limits_)); }
		catch (...) { store_.cancel_replacement(*replacement); throw; }
		return CheckpointId(checkpoint_owner_, token);
	}
	void attach_capture(const CheckpointId& id, CaptureMetadata capture) {
		auto& operation = checkpoint(id);
		if (operation.phase != Phase::Reserved || !capture.through || !capture.term) { throw std::invalid_argument("invalid checkpoint capture phase or boundary"); }
		std::get<Local>(operation.mode).capture = capture; operation.phase = Phase::BeginApplication;
	}
	SubmitResult offer_application_chunk(const CheckpointId& id, std::string_view bytes, bool final = false) {
		if (closing_) { return SubmitResult::Busy; }
		auto& operation = checkpoint(id);
		if (operation.cancel_reason) { return SubmitResult::Busy; }
		if ((operation.phase != Phase::BeginApplication && operation.phase != Phase::Application) || operation.final_offered) {
			throw std::invalid_argument("checkpoint no longer accepts application chunks");
		}
		if (bytes.size() > 65536 || bytes.size() > operation.application_cap - operation.offered_bytes) { throw std::length_error("checkpoint application chunk bound"); }
		if (operation.chunk) { return SubmitResult::Busy; }
		operation.chunk.emplace(); std::copy(bytes.begin(), bytes.end(), operation.chunk->bytes.begin());
		operation.chunk->length = bytes.size(); operation.chunk->final = final;
		operation.offered_bytes += bytes.size(); operation.final_offered = final;
		return SubmitResult::Accepted;
	}
	bool checkpoint_active(const CheckpointId& id) const noexcept {
		return !fenced() && id.owner_ == checkpoint_owner_ && checkpoint_ && id.token_ == checkpoint_->token && std::holds_alternative<Local>(checkpoint_->mode);
	}
	CancelResult cancel_checkpoint(const CheckpointId& id) {
		if (!checkpoint_active(id)) { return CancelResult::Stale; }
		if (publication_started(checkpoint_->phase)) { return CancelResult::TooLate; }
		if (checkpoint_->cancel_reason) { return CancelResult::Pending; }
		if (checkpoint_io_pending()) { checkpoint_->cancel_reason = SnapshotReason::Canceled; cutover_debt_ = false; return CancelResult::Pending; }
		try { dispose_checkpoint(SnapshotReason::Canceled); return CancelResult::Canceled; }
		catch (const std::exception& error) { fail(error.what()); throw; }
	}

	std::optional<SnapshotId> reserve_snapshot(SnapshotContext context) {
		if (!snapshot_limits_) { throw std::invalid_argument("snapshot reception is disabled"); }
		validate_snapshot(context.descriptor, {configuration_.cluster, configuration_.configuration, snapshot_limits_->application_format, snapshot_limits_->application_bytes});
		if (!context.request || !context.transfer || !context.leader_term || context.descriptor.term > context.leader_term ||
			// Any authenticated incarnation of the group may lead it (D5), not only a founding voter.
			context.authenticated_peer == configuration_.local || context.authenticated_peer == 0 ||
			(core_ && context.leader_term < core_->term())) { throw std::invalid_argument("invalid snapshot sender context"); }
		if (!ready() || checkpoint_ || snapshot_result_) { return std::nullopt; }
		if (next_checkpoint_ == std::numeric_limits<Token>::max()) { throw std::length_error("snapshot identity exhausted"); }
		auto replacement = store_.reserve_replacement(context.descriptor.application_bytes, checkpoint_detail::maximum_size(limits_));
		if (!replacement) { return std::nullopt; }
		auto token = ++next_checkpoint_;
		try {
			checkpoint_ = std::make_unique<Checkpoint>(*replacement, token, context.descriptor.application_bytes, checkpoint_detail::maximum_size(limits_));
			checkpoint_->mode.emplace<Incoming>(std::move(context)); checkpoint_->phase = Phase::BeginApplication;
		} catch (...) { checkpoint_.reset(); store_.cancel_replacement(*replacement); throw; }
		return SnapshotId(checkpoint_owner_, token);
	}
	SnapshotOffer offer_snapshot_chunk(const SnapshotId& id, std::uint64_t offset, std::string_view bytes, bool final = false) {
		if (closing_) { return {SubmitResult::Busy, offset}; }
		auto& operation = snapshot(id);
		if (operation.cancel_reason) { return {SubmitResult::Busy, operation.offered_bytes}; }
		if ((operation.phase != Phase::BeginApplication && operation.phase != Phase::Application) || operation.final_offered) { throw std::invalid_argument("snapshot no longer accepts input"); }
		if (offset != operation.offered_bytes) { throw std::invalid_argument("snapshot input offset is not sequential"); }
		if (bytes.size() > 65536 || bytes.size() > operation.application_cap - offset) { throw std::length_error("snapshot chunk or image bound"); }
		if ((!final && bytes.empty()) || (final && offset + bytes.size() != operation.application_cap)) { throw std::invalid_argument("invalid snapshot final marker"); }
		if (operation.chunk) { return {SubmitResult::Busy, operation.offered_bytes}; }
		operation.chunk.emplace(); std::copy(bytes.begin(), bytes.end(), operation.chunk->bytes.begin());
		operation.chunk->length = bytes.size(); operation.chunk->final = final;
		operation.offered_bytes += bytes.size(); operation.final_offered = final;
		return {SubmitResult::Accepted, operation.offered_bytes};
	}
	std::optional<ValidationView> validation_chunk() const {
		if (closing_ || fenced() || !checkpoint_ || checkpoint_->cancel_reason) { return std::nullopt; }
		auto incoming = std::get_if<Incoming>(&checkpoint_->mode);
		if (!incoming || !incoming->view) { return std::nullopt; }
		const auto& chunk = *checkpoint_->chunk;
		return ValidationView{SnapshotId(checkpoint_owner_, checkpoint_->token), chunk.token, chunk.offset, std::span<const char>(chunk.bytes.data(), chunk.length), chunk.final};
	}
	ValidationAck consume_validation(const SnapshotId& id, Token token) {
		if (closing_) { return ValidationAck::NotReady; }
		if (fenced()) { return ValidationAck::Fenced; }
		auto operation = find_snapshot(id); if (!operation) { return ValidationAck::Stale; }
		if (operation->cancel_reason) { return ValidationAck::NotReady; }
		auto& incoming = std::get<Incoming>(operation->mode);
		if (!incoming.view || operation->chunk->token != token) { return ValidationAck::Stale; }
		incoming.view = false;
		if (operation->chunk->final) { incoming.eof = token; operation->phase = Phase::AwaitSemantic; }
		else if (incoming.verifier->offset() == operation->application_cap) { operation->phase = Phase::FinishVerification; }
		operation->chunk.reset(); return ValidationAck::Accepted;
	}
	ValidationAck validation_succeeded(const SnapshotId& id, Token eof) {
		if (closing_) { return ValidationAck::NotReady; }
		if (fenced()) { return ValidationAck::Fenced; }
		auto operation = find_snapshot(id); if (!operation) { return ValidationAck::Stale; }
		if (operation->cancel_reason) { return ValidationAck::NotReady; }
		auto& incoming = std::get<Incoming>(operation->mode);
		if (!incoming.eof || incoming.view) { return ValidationAck::NotReady; }
		if (incoming.eof != eof || operation->phase != Phase::AwaitSemantic) { return ValidationAck::Stale; }
		operation->phase = Phase::Validated; return ValidationAck::Accepted;
	}
	bool snapshot_validated(const SnapshotId& id) const noexcept {
		return !fenced() && checkpoint_ && id.owner_ == checkpoint_owner_ && id.token_ == checkpoint_->token &&
			std::holds_alternative<Incoming>(checkpoint_->mode) && !checkpoint_->cancel_reason && checkpoint_->phase == Phase::Validated;
	}
	// Where the incoming install stands: the storage steps it completed, counted by advance_install
	// (docs/mechanisms/snapshot-progress.md).
	std::optional<std::uint64_t> snapshot_position(const SnapshotId& id) const noexcept {
		if (fenced() || !checkpoint_ || id.owner_ != checkpoint_owner_ || id.token_ != checkpoint_->token || !std::holds_alternative<Incoming>(checkpoint_->mode)) { return std::nullopt; }
		return checkpoint_->moved;
	}
	bool snapshot_canceling(const SnapshotId& id) const noexcept {
		return checkpoint_ && id.owner_ == checkpoint_owner_ && id.token_ == checkpoint_->token && std::holds_alternative<Incoming>(checkpoint_->mode) && checkpoint_->cancel_reason.has_value();
	}
	std::optional<SnapshotContext> snapshot_context(const SnapshotId& id) const noexcept {
		if (fenced() || !checkpoint_ || id.owner_ != checkpoint_owner_ || id.token_ != checkpoint_->token) { return std::nullopt; }
		auto incoming = std::get_if<Incoming>(&checkpoint_->mode); return incoming ? std::optional<SnapshotContext>{incoming->context} : std::nullopt;
	}
	// The incoming image's verified bytes, from its verified EOF until the snapshot ends.
	kronuz::journal::ArtifactReader* snapshot_image(const SnapshotId& id) {
		auto operation = fenced() ? nullptr : find_snapshot(id);
		auto incoming = operation && !operation->cancel_reason ? std::get_if<Incoming>(&operation->mode) : nullptr;
		return incoming && incoming->reader ? &*incoming->reader : nullptr;
	}
	CancelResult reject_snapshot_validation(const SnapshotId& id) { return cancel_snapshot(id, SnapshotReason::InvalidApplication); }
	CancelResult cancel_snapshot(const SnapshotId& id) { return cancel_snapshot(id, SnapshotReason::Canceled); }
	const SnapshotResult* pending_snapshot_result() const noexcept { return snapshot_result_.get(); }
	std::uint32_t snapshot_window() const noexcept { return snapshot_limits_ ? snapshot_limits_->window : 1; }
	std::optional<SnapshotPolicy> snapshot_policy() const { return snapshot_limits_ ? std::optional<SnapshotPolicy>{{configuration_.cluster, configuration_.configuration, snapshot_limits_->application_format, snapshot_limits_->application_bytes}} : std::nullopt; }
	const FixedConfiguration& configuration() const noexcept { return configuration_; }
	const Limits& limits() const noexcept { return limits_; }
	std::optional<SnapshotResult> take_snapshot_result() {
		std::optional<SnapshotResult> result;
		if (snapshot_result_) { result.emplace(std::move(*snapshot_result_)); snapshot_result_.reset(); }
		return result;
	}
	SubmitResult request_install(const SnapshotId& id) {
		if (closing_) { return SubmitResult::Busy; }
		if (fenced()) { return SubmitResult::Fenced; }
		auto& operation = snapshot(id);
		if (operation.cancel_reason) { return SubmitResult::Busy; } auto& incoming = std::get<Incoming>(operation.mode);
		if (incoming.requested) { return SubmitResult::Accepted; }
		if (operation.phase != Phase::Validated) { return SubmitResult::Busy; }
		try {
			auto permit = store_.reserve_append(kronuz::journal::AdmissionClass::Control, storage_batch_size(true, false));
			if (!permit) { return SubmitResult::Pressure; }
			incoming.cutover_permit = std::move(permit); incoming.requested = true; operation.phase = Phase::Cutover; cutover_debt_ = true;
			return SubmitResult::Accepted;
		} catch (const std::exception& error) { fail(error.what()); return SubmitResult::Fenced; }
	}
	std::optional<SnapshotActivation> snapshot_activation() const {
		if (closing_ || fenced() || !checkpoint_ || delivered_ || application_ || activation_completion_) { return std::nullopt; }
		auto incoming = std::get_if<Incoming>(&checkpoint_->mode);
		if (!incoming || !incoming->activation) { return std::nullopt; }
		return SnapshotActivation{SnapshotId(checkpoint_owner_, checkpoint_->token), incoming->activation->token, incoming->context.descriptor};
	}
	ValidationAck snapshot_activated(const SnapshotId& id, Token token) {
		if (fenced()) { return ValidationAck::Fenced; }
		auto operation = find_snapshot(id); if (!operation) { return ValidationAck::Stale; }
		if (operation->cancel_reason) { return ValidationAck::NotReady; }
		auto& incoming = std::get<Incoming>(operation->mode);
		if (!incoming.activation) { return ValidationAck::NotReady; }
		if (incoming.activation->token != token) { return ValidationAck::Stale; }
		if (activation_completion_) { return ValidationAck::Stale; }
		if (!snapshot_activation()) { return ValidationAck::NotReady; }
		activation_completion_ = InstallActivated{token}; return ValidationAck::Accepted;
	}
	ValidationAck snapshot_activation_failed(const SnapshotId& id, Token token) {
		if (closing_) { return ValidationAck::NotReady; }
		if (fenced()) { return ValidationAck::Fenced; }
		auto operation = find_snapshot(id); if (!operation) { return ValidationAck::Stale; }
		if (operation->cancel_reason) { return ValidationAck::NotReady; }
		auto& incoming = std::get<Incoming>(operation->mode);
		if (!incoming.activation) { return ValidationAck::NotReady; }
		if (incoming.activation->token != token) { return ValidationAck::Stale; }
		fail("snapshot application activation failed"); return ValidationAck::Accepted;
	}

	std::optional<SourceInfo> snapshot_source() const {
		if (closing_ || fenced() || !source_ || (source_->phase != SourcePhase::Streaming && source_->phase != SourcePhase::AwaitResult) || !core_->snapshot_sending(source_->peer, source_->key)) { return std::nullopt; }
		return SourceInfo{SourceId(source_owner_, source_->token), source_->peer, source_->key, source_->descriptor};
	}
	// The index-th chunk read ahead past the acknowledged offset, oldest first.
	std::optional<SourceChunk> source_chunk(std::size_t index = 0) const {
		if (!snapshot_source() || index >= source_->ready) { return std::nullopt; }
		auto slot = (source_->head + index) % source_->slots.size(); auto& chunk = source_->slots[slot];
		return SourceChunk{SourceId(source_owner_, source_->token), chunk.view, chunk.offset, std::span<const char>(source_->buffer.data() + slot * 65536, chunk.count), chunk.final};
	}
	ValidationAck consume_source(const SourceId& id, Token chunk) {
		if (fenced()) { return ValidationAck::Fenced; }
		refresh_source();
		if (!source_ || id.owner_ != source_owner_ || id.token_ != source_->token || !source_->ready || source_->slots[source_->head].view != chunk) { return ValidationAck::Stale; }
		auto& oldest = source_->slots[source_->head]; source_->offset += oldest.count; auto final = oldest.final; oldest = {};
		source_->head = (source_->head + 1) % source_->slots.size(); --source_->ready;
		if (final) { source_->phase = SourcePhase::AwaitResult; }
		source_progressed(); return ValidationAck::Accepted;
	}
	// The peer reports its install moving after the final Credit: the flight progressed.
	ValidationAck source_installing(const SourceId& id) {
		if (fenced()) { return ValidationAck::Fenced; }
		refresh_source();
		if (!source_ || id.owner_ != source_owner_ || id.token_ != source_->token || source_->phase != SourcePhase::AwaitResult) { return ValidationAck::Stale; }
		source_progressed(); return ValidationAck::Accepted;
	}
	std::size_t snapshot_buffer_capacity() const noexcept { return (source_ ? source_->buffer.size() : 0) + (checkpoint_ ? 65536 : 0); }
	ValidationAck source_peer_failed(NodeId peer) {
		if (fenced()) { return ValidationAck::Fenced; }
		refresh_source(); if (!source_ || source_->peer != peer) { return ValidationAck::NotReady; }
		return source_failed(SourceId(source_owner_, source_->token));
	}
	ValidationAck source_failed(const SourceId& id) {
		if (fenced()) { return ValidationAck::Fenced; }
		refresh_source();
		if (!source_ || id.owner_ != source_owner_ || id.token_ != source_->token) { return ValidationAck::Stale; }
		source_->verifier.reset(); source_->reader.reset(); source_->ready = 0; source_->phase = SourcePhase::Failed;
		return ValidationAck::Accepted;
	}
	// Before Start nothing is admitted, so no maintenance falls due: a turn refused with Pressure
	// reclaims instead, until a whole pass has run. Pressure before Start is then final: the store
	// is above its control headroom (docs/mechanisms/deadlines.md).
	TurnResult run_one(Tick current_time) {
		const auto result = turn(current_time);
		if (result != TurnResult::Pressure || started_ || reclaimed_) { return result; }
		try {
			if (scheduling_.async_storage) { start_maintenance_io(store_.begin_reclaim(1), MaintenanceKind::Reclaim); return TurnResult::IOPending; }
			reclaimed_ |= store_.reclaim_step(scheduling_.scan_entries).complete; return TurnResult::Maintenance;
		} catch (const std::exception& error) { fail(error.what()); return TurnResult::Fenced; }
	}
private:
	TurnResult turn(Tick current_time) {
		if (closing_) { return retirement_turn(); }
		if (store_.fenced() && !failed_) { fail("storage fenced outside worker"); }
		if (fenced()) { return TurnResult::Fenced; }
		if (!core_ && !from_capture_) { throw std::logic_error("worker not opened"); }
		refresh_source();
		if (core_) { core_->retire_log(); }  // a founding has no Core until its record is durable
		try {
			if (maintenance_io_) {
				if (steps_application()) { auto value = *application_; application_.reset(); ingest(core_->step(value)); return TurnResult::Completed; }
				if (!maintenance_io_->done()) {
					if (core_ && core_->busy()) { if (output_.empty()) { ingest(core_->step(current_time)); } }
					else if (core_ && !persist_ && !completion_ && !application_ && output_.empty()) {
						// A cutover owed: the capture persists first, so the Tick drives nothing but a leased leader's keepalives.
						if (cutover_debt_) { ingest(core_->lease_tick(current_time)); } else { submit(current_time, true); }
					}
					return TurnResult::IOPending;
				}
				finish_maintenance_io(); return fenced() ? TurnResult::Fenced : TurnResult::Maintenance;
			}
			if (io_job_) {
				// A leased leader's keepalives go while it persists: into an empty output batch only.
				if (!io_job_->done() && !output_.empty()) { return TurnResult::IOPending; }
				if (!io_job_->done()) {
					if (io_persist_token_ && core_->busy()) { ingest(core_->step(current_time)); }
					return TurnResult::IOPending;
				}
				io_job_->result();
				if (io_persist_token_) { completion_ = Persisted{*io_persist_token_}; ++foreground_; }
				else { initialization_.clear(); }
				io_job_.reset(); maintenance_io_.reset(); io_persist_token_.reset(); io_dispatched_ = false; return TurnResult::Stored;
			}
			if (!store_.accounting()) { store_.inventory_step(scheduling_.scan_entries); return TurnResult::Inventory; }
			if (!initialization_.empty()) {
				auto permit = store_.reserve_append(kronuz::journal::AdmissionClass::Control, initialization_.size());
				if (!permit) { return TurnResult::Pressure; }
				log_sequence_ = store_.frontier().sequence + 1; options_founded_ = options_record(initialization_);
				if (scheduling_.async_appends) {
					io_job_ = store_.begin_append(std::move(*permit), initialization_); io_dispatched_ = false;
					return TurnResult::IOPending;
				}
				store_.append(*permit, initialization_); initialization_.clear(); return TurnResult::Stored;
			}
			if (from_capture_) { return founding_step(); }
			if (maintenance_due() && !(scheduling_.async_storage && persist_)) {
				if (timer_due_ && !cutover_debt_ && !core_->busy() && output_.empty() && !completion_ && !application_) {
					auto result = submit(current_time, true);
					if (result == SubmitResult::Accepted) { timer_due_ = false; return TurnResult::Idle; }
					if (result == SubmitResult::Fenced) { return TurnResult::Fenced; }
				}
				maintenance(); return fenced() ? TurnResult::Fenced : maintenance_io_ ? TurnResult::IOPending : capture_funding_pressure_ ? TurnResult::Pressure : TurnResult::Maintenance;
			}
			if (persist_) {
				auto encoded = encode_storage_batch(persist_->batch);
				if (persist_->batch.log) { log_sequence_ = store_.frontier().sequence + 1; }
				if (scheduling_.async_appends) {
					io_job_ = store_.begin_append(std::move(*persist_permit_), encoded); persist_permit_.reset();
					io_persist_token_ = persist_->token; persist_.reset(); io_dispatched_ = false;
					return TurnResult::IOPending;
				}
				store_.append(*persist_permit_, encoded); persist_permit_.reset();
				completion_ = Persisted{persist_->token}; persist_.reset(); ++foreground_; return TurnResult::Stored;
			}
			if (!output_.empty()) {
				if (preparation_runnable() || source_ || installation_waiting()) { maintenance(); return fenced() ? TurnResult::Fenced : maintenance_io_ ? TurnResult::IOPending : capture_funding_pressure_ ? TurnResult::Pressure : TurnResult::Maintenance; }
				return TurnResult::Blocked;
			}
			if (application_) {
				auto value = *application_; application_.reset(); ingest(core_->step(value)); ++foreground_; return TurnResult::Completed;
			}
			if (completion_) {
				// Advance time while persistence still owns the Core slot. This
				// cannot campaign and consumes no additional reservation; a leased
				// leader's keepalives join the completion's one output batch.
				auto actions = core_->step(current_time);
				auto value = *completion_; completion_.reset();
				if (checkpoint_ && checkpoint_->phase == Phase::Completion && checkpoint_->persistence_token == value.token && std::holds_alternative<Local>(checkpoint_->mode)) {
					pending_publication_ = Publication{LogBoundary{std::get<Local>(checkpoint_->mode).capture->through, std::get<Local>(checkpoint_->mode).capture->term}, snapshot_limits_ ? std::optional<std::uint32_t>{snapshot_limits_->application_format} : std::nullopt, store_.frontier().generation};
					checkpoint_.reset(); cutover_debt_ = false;
				}
				for (auto& action : core_->step(value)) { actions.push_back(std::move(action)); }
				ingest(std::move(actions));
				if (pending_publication_ && !fenced()) { published_ = pending_publication_; pending_publication_.reset(); }
				++foreground_; return TurnResult::Completed;
			}
			if (activation_completion_) {
				ingest(core_->step(current_time)); auto value = *activation_completion_; activation_completion_.reset();
				ingest(core_->step(value)); ++foreground_; return TurnResult::Completed;
			}
			// An installed image waits for its activation, which only the application moves.
			if (installation_waiting()) { if (core_->busy()) { ingest(core_->step(current_time)); } return TurnResult::Blocked; }
			if (timer_blocked_ && !cutover_debt_) {
				auto result = submit(current_time, true);
				if (result == SubmitResult::Accepted) { timer_blocked_ = false; timer_due_ = true; return TurnResult::Idle; }
				if (result == SubmitResult::Fenced) { return TurnResult::Fenced; }
				maintenance(); return fenced() ? TurnResult::Fenced : maintenance_io_ ? TurnResult::IOPending : capture_funding_pressure_ ? TurnResult::Pressure : TurnResult::Maintenance;
			}
			// A held frame steps before the next checkpoint or source operation, which it would wait out.
			if (steps_held()) { return submit_held(); }
			if (preparation_runnable() || source_runnable()) {
				// Before freeze, sustained preparation cannot postpone protocol
				// timers. Alternate an admitted timer opportunity with maintenance.
				if (!cutover_debt_ && timer_due_) {
					auto result = submit(current_time, true);
					if (result == SubmitResult::Accepted) { timer_due_ = false; return TurnResult::Idle; }
					if (result == SubmitResult::Fenced) { return TurnResult::Fenced; }
				}
				maintenance(); return fenced() ? TurnResult::Fenced : maintenance_io_ ? TurnResult::IOPending : capture_funding_pressure_ ? TurnResult::Pressure : TurnResult::Maintenance;
			}
			auto result = try_submit(current_time);
			return result == SubmitResult::Accepted ? TurnResult::Idle : result == SubmitResult::Pressure ? TurnResult::Pressure :
				result == SubmitResult::Fenced ? TurnResult::Fenced : TurnResult::Blocked;
		} catch (const std::exception& error) { fail(error.what()); return TurnResult::Fenced; }
	}
private:
	// A capture's founding (create_from_capture), past the Store's census: the checkpoint's
	// reservation, the application chunks, the bundle, and the publication, whose durable turn
	// readies the group.
	TurnResult founding_step() {
		if (!checkpoint_) {
			// The capture's size is not known ahead: the application takes what the pool funds now.
			const auto floor = checkpoint_floor(0);
			const auto available = store_.accounting()->replacement_available;
			if (!kronuz::journal::detail::resources_fit(floor, available)) { throw checkpoint_exceeds_pool(); }
			const auto cap = std::min(available.logical_bytes - floor.logical_bytes, artifact_limit(snapshot_limits_));
			auto replacement = store_.reserve_replacement(cap, checkpoint_detail::maximum_size(limits_));
			if (!replacement) { throw std::logic_error("the founding checkpoint's replacement was refused"); }
			try {
				checkpoint_ = std::make_unique<Checkpoint>(*replacement, ++next_checkpoint_, cap, checkpoint_detail::maximum_size(limits_));
				checkpoint_->mode.emplace<Local>(Local{from_capture_->capture});
				checkpoint_->sequence = capture_sequence; checkpoint_->phase = Phase::BeginApplication;
			} catch (...) { checkpoint_.reset(); store_.cancel_replacement(*replacement); throw; }
			return TurnResult::Maintenance;
		}
		if (!preparation_runnable()) { return TurnResult::Blocked; }  // the next chunk
		prepare_one();
		return fenced() ? TurnResult::Fenced : maintenance_io_ ? TurnResult::IOPending : TurnResult::Maintenance;
	}
	// The founding's record is durable: the group opens at the capture's state, unstarted.
	void founded() {
		const auto& capture = from_capture_->capture;
		open_core(std::move(from_capture_->state));
		published_ = Publication{{capture.through, capture.term}, snapshot_limits_ ? std::optional<std::uint32_t>{snapshot_limits_->application_format} : std::nullopt, store_.frontier().generation};
		checkpoint_.reset(); from_capture_.reset();
	}
	// Holds a frame the Worker cannot step yet, one Receive per sender (docs/mechanisms/read-lease.md,
	// "The lease step"). Read leases without follower batching: any frame, its lease part stepped, so
	// its link reads on; a later one takes its place, the held one lost as on the wire. D15, while a
	// batch persists: a leader's appends that continue the held chain within the bounds, stepped as
	// one Receive; plan_event validated them.
	bool hold(Receive& receive) {
		if (!ready() || !receive.more.empty()) { return false; }
		auto slot = std::find_if(held_.begin(), held_.end(), [&](const Receive& held) { return held.authenticated_peer == receive.authenticated_peer; });
		if (!scheduling_.follower_batch_bytes || !scheduling_.follower_batch_entries) {
			if (!timing_.lease_drift) { return false; }
			if (slot == held_.end()) { held_.push_back(std::move(receive)); } else { *slot = std::move(receive); }
			return true;
		}
		auto append = std::get_if<AppendRequest>(&receive.message);
		if (!core_->busy() || !append || append->entries.empty() || (!held_.empty() && slot == held_.end())) { return false; }
		if (slot != held_.end()) {
			const auto& last = slot->more.empty() ? std::get<AppendRequest>(slot->message) : slot->more.back();
			if (append->term != last.term || append->previous != last.previous + last.entries.size()) { return false; }
		}
		std::size_t bytes = 0;
		for (const auto& e : append->entries) { bytes += e.payload.size(); }
		if (held_entries_ > scheduling_.follower_batch_entries || append->entries.size() > scheduling_.follower_batch_entries - held_entries_ || held_bytes_ > scheduling_.follower_batch_bytes || bytes > scheduling_.follower_batch_bytes - held_bytes_) { return false; }
		held_bytes_ += bytes; held_entries_ += append->entries.size();
		if (slot == held_.end()) { held_.push_back(std::move(receive)); }
		else { slot->at = std::max(slot->at, receive.at); slot->more.push_back(std::move(*append)); }
		return true;
	}
	bool holds(NodeId peer) const noexcept {
		return std::any_of(held_.begin(), held_.end(), [&](const Receive& held) { return held.authenticated_peer == peer; });
	}
	// A held frame steps at the first turn whose Worker does not wait, before the next checkpoint or
	// source operation; until then it stays held (D15's chain too: stepped, it would be held again).
	bool steps_held() const noexcept { return !held_.empty() && !waits(nullptr, false); }
	// Read leases: an application owed while a maintenance operation is out steps without waiting
	// for it (it needs no storage); left owed it holds every Tick, and a leader's lease reads at its
	// applied index (read-lease.md, "The lease step").
	bool steps_application() const noexcept { return application_ && timing_.lease_drift && maintenance_io_ && !maintenance_io_->done() && output_.empty(); }
	// Steps the oldest held frame (D15's chain at its newest receipt: the vote guard runs from it).
	// Refused, it is dropped: its sender resends what it hears nothing about; a leased Worker that
	// waits again holds it again.
	TurnResult submit_held() {
		Event event = std::move(held_.front()); held_.erase(held_.begin());
		if (held_.empty()) { held_bytes_ = held_entries_ = 0; }
		const auto result = submit_retained(event, false);
		return result == SubmitResult::Accepted ? TurnResult::Idle : result == SubmitResult::Pressure ? TurnResult::Pressure :
			result == SubmitResult::Fenced ? TurnResult::Fenced : TurnResult::Blocked;
	}
	TurnResult retirement_turn() {
		try {
			if (maintenance_io_) {
				if (!maintenance_io_->done()) { return TurnResult::IOPending; }
				// Observe the actual accepted preparation/publication outcome.
				// A published image may be activated by recovery after shutdown.
				finish_maintenance_io(); return TurnResult::Stored;
			}
			if (io_job_) {
				if (!io_job_->done()) { return TurnResult::IOPending; }
				io_job_->result(); io_job_.reset(); io_persist_token_.reset(); io_dispatched_ = false;
				return TurnResult::Stored;
			}
			if (checkpoint_) {
				// Completion denotes an actually published manifest. Earlier
				// phases own known staging artifacts, not durable publication.
				if (checkpoint_->phase != Phase::Completion) { store_.cancel_replacement(checkpoint_->replacement); }
				checkpoint_.reset();
			}
			source_.reset(); snapshot_result_.reset(); published_.reset(); pending_publication_.reset();
			completion_.reset(); application_.reset(); activation_completion_.reset(); initialization_.clear();
			release_permits(); delivered_ = 0;
			detail::RetirementBudget budget{32, limits_.command_bytes};
			if (persist_) {
				if (persist_->batch.log && !detail::retire_entries(persist_->batch.log->entries, budget)) { return TurnResult::Maintenance; }
				persist_.reset();
			}
			if (!detail::retire_actions(output_, budget)) { return TurnResult::Maintenance; }
			terminal_.reset();
			// Before the Core retires its log: whether the close supersedes the batches after the checkpoint.
			if (core_ && core_->closed_state()) { ballot_close_ = closes_over_ballot(); }
			if (core_) { core_->begin_retirement(); core_->retirement_step(budget); }
			if (!drained()) { return TurnResult::Maintenance; }
			close_store(); return TurnResult::Idle;
		} catch (const std::exception& error) {
			// Originals reaching this branch are terminal. Preserve the existing
			// storage fence, but do not bulk-clear retained protocol payloads.
			failed_ = true; store_.fence_storage();
			checkpoint_.reset(); source_.reset();
			io_job_.reset(); maintenance_io_.reset(); io_persist_token_.reset(); io_dispatched_ = false;
			terminal_ = Fenced{error.what()}; return TurnResult::Fenced;
		}
	}
	// A drained Worker hands its shared group back to the host. Its last record a checkpoint
	// covering every batch, or followed only by hard-state batches (a ballot) that its closed hard
	// state supersedes (docs/mechanisms/lazy-noop.md), the Store closes into the host's table and
	// the host keeps nothing of it; otherwise (fenced, or a log change after the checkpoint) the
	// group is released when the Store ends, its records durable in the log (journal's
	// docs/mechanisms/group-lifetime.md). A close that fails fences the Store, which then releases
	// the group as a fenced one does; the host keeps the group in doubt until it reopens
	// (journal's Host::hold refuses it).
	void close_store() {
		// A founding never published has no record: the Store's end releases it, absent.
		if (store_closed_ || !store_.shared() || fenced() || !store_.accounting() || from_capture_) { return; }
		const auto frontier = store_.frontier();
		std::string closed;
		if (frontier.sequence != frontier.base_sequence) {
			if (!ballot_close_) { return; }
			closed = encode_closed_hard(core_->durable_hard_state(), configuration_);
		}
		try { store_.close(closed, close_deferred_ ? Close::deferred : Close::now); store_closed_ = true; }
		catch (const std::exception& error) { failed_ = true; store_.fence_storage(); terminal_ = Fenced{error.what()}; }
		catch (...) { failed_ = true; store_.fence_storage(); terminal_ = Fenced{"closing the store failed"}; }
	}
	// The batches after the checkpoint hold only hard state: the Core can close (closed_state)
	// with its log at its base, and no record that changed the log follows the checkpoint, but
	// for a founding record after a bare checkpoint that recovery rebuilds from the options.
	bool closes_over_ballot() const {
		if (!store_.shared() || fenced() || !store_.accounting() || core_->last_index() != core_->base_index()) { return false; }
		const auto frontier = store_.frontier();
		return log_sequence_ <= frontier.base_sequence || (log_sequence_ == 1 && bare(frontier) && options_founded_);
	}
	// A created group's frontier: its first record, a checkpoint record with no checkpoint.
	static bool bare(const kronuz::journal::Frontier& frontier) noexcept {
		return frontier.base_sequence == 0 && frontier.version == 1 && !frontier.checkpoint && frontier.dependencies.empty();
	}
	// The least peak journal's checkpoint_plan gives a checkpoint of this cap: two artifacts,
	// the bundle at its bound and the application at its cap (a shared group's exact peak; an
	// owned store's adds its data file's header and manifest).
	kronuz::journal::StorageResources checkpoint_floor(std::uint64_t application_cap) const {
		const std::uint64_t header = kronuz::journal::detail::artifact_header_size, bundle = checkpoint_detail::maximum_size(limits_);
		if (application_cap > std::numeric_limits<std::uint64_t>::max() - 2 * header - bundle) { return {std::numeric_limits<std::uint64_t>::max(), 2}; }
		return {2 * header + bundle + application_cap, 2};
	}
	enum class MaintenanceKind { Reclaim, BeginApplication, Application, SealApplication, OpenVerification, Readback, BeginBundle, Bundle, SealBundle, Publish, SourceOpen, SourceVerify, SourceRead };

	std::optional<Membership> founding() const { return founding_ ? std::optional<Membership>(*founding_) : std::nullopt; }
	std::string initial_record() const { return configuration_.voters.empty() ? encode_join(configuration_) : encode_initialization(configuration_, founding()); }
	// A founding record the options alone rebuild: a voter's, with no founding roles or limits.
	bool options_record(std::string_view record) const { return !configuration_.voters.empty() && record == encode_initialization(configuration_); }
	void open_core(RecoveredState state) {
		core_ = std::make_unique<Core>(configuration_, std::move(state), limits_, timing_, scheduling_.flow, scheduling_.retained);
		core_->write_version(write_version_);
	}
	RecoveredState initial_state() const {
		RecoveredState state{configuration_, {}, 0, 0, {}, 0};
		if (configuration_.voters.empty()) { state.membership = Membership{}; }
		else if (founding_ && !options_record(initial_record())) { state.membership = *founding_; }
		return state;
	}
	// The group's largest record, an operating-limit batch or the founding record, must fit one
	// empty segment of the host's turn log; a larger one fences its group at the first append.
	void validate_turn_room(const kronuz::journal::TurnLogOptions& turns) const {
		const auto batch = storage_batch_size(true, true, std::max(limits_.rpc_entries, scheduling_.follower_batch_entries),
			std::max(limits_.rpc_bytes, scheduling_.follower_batch_bytes));
		const auto cost = kronuz::journal::turn_log_detail::record_cost(std::max(storage_detail::maximum_initialization_size, batch));
		if (cost > kronuz::journal::turn_log_detail::turn_room(turns.segment_bytes, turns.block_bytes)) {
			throw std::invalid_argument("worker batch exceeds the host's turn room");
		}
	}
	void validate_configuration(const kronuz::journal::AdmissionLimits& admission) {
		replacement_pool_ = admission.replacement_pool;
		Core validate(configuration_, initial_state(), limits_, timing_, scheduling_.flow, scheduling_.retained);
		if (!scheduling_.foreground_burst || scheduling_.foreground_burst > 1048576 || !scheduling_.scan_entries || scheduling_.scan_entries > 4096 ||
			admission.control_slots < 3 || admission.maximum_tickets < 5) { throw std::invalid_argument("invalid worker scheduling or control slots"); }
		if (!kronuz::journal::detail::resources_fit(continuation_pack(limits_, scheduling_.retained), admission.control_pool)) { throw std::invalid_argument("worker control pool cannot fund continuation pack"); }
		// Checked bounds for one complete Core action batch, including internal
		// persistence and checkpoint actions. No unbounded output queue exists.
		// A leader sends to every member, learners included; a group's limits stay within the
		// node's (R16).
		// A leased leader's keepalives may join a completion's batch: one more send per member.
		output_count_ = checked_add(checked_multiply(limits_.reads, 2), checked_add(checked_multiply(ceilings.members, 5), checked_add(16, scheduling_.retained.batch_entries)));
		output_payload_ = checked_add(scheduling_.retained.log_bytes, checked_multiply(checked_add(checked_multiply(ceilings.members, 2), 2), limits_.rpc_bytes));
		output_entries_ = checked_add(scheduling_.retained.log_entries, checked_multiply(checked_add(checked_multiply(ceilings.members, 2), 2), limits_.rpc_entries));
	}
	SubmitResult submit(Event event, bool maintenance_tick) {
		return submit_retained(event, maintenance_tick);
	}
	SubmitResult submit_retained(Event& event, bool maintenance_tick) {
		if (maintenance_tick && !std::holds_alternative<Tick>(event)) { throw std::logic_error("maintenance admission requires Tick"); }
		// Validate even under backpressure; internal events never enter here.
		auto plan = plan_event(event, core_ && core_->busy(), limits_, scheduling_.retained);
		// A leader's Tick campaigns for nothing: it is planned as the D3 removal it proposes, if any.
		if (core_ && core_->role() == Role::Leader && std::holds_alternative<Tick>(event)) {
			auto removal = core_->removal();
			plan = removal ? plan_event(ChangeMembership{0, std::move(*removal)}, false, limits_, scheduling_.retained) : EventAdmissionPlan{};
		}
		if (store_.fenced() && !failed_) { fail("storage fenced outside worker"); }
		if (fenced()) { return SubmitResult::Fenced; }
		auto* proposal = std::get_if<Propose>(&event);
		auto* receive = std::get_if<Receive>(&event);
		const bool waiting = waits(proposal, maintenance_tick);
		// Read leases: a frame the Worker cannot step now (it waits, or its sender's held frame is
		// ahead of it) has its lease part stepped; one with nothing else left is done, any other takes
		// its sender's slot (docs/mechanisms/read-lease.md, "The lease step").
		if (receive && timing_.lease_drift && (waiting || holds(receive->authenticated_peer))) {
			if (!ready() || !output_.empty()) { return SubmitResult::Busy; }
			try {
				auto step = core_->lease_step(*receive);
				ingest(std::move(step.actions));
				if (fenced()) { return SubmitResult::Fenced; }
				if (step.done) { return SubmitResult::Accepted; }
			} catch (const std::exception& error) { fail(error.what()); return SubmitResult::Fenced; }
			return hold(*receive) ? SubmitResult::Accepted : SubmitResult::Busy;
		}
		if (receive && !timing_.lease_drift && hold(*receive)) { return SubmitResult::Accepted; }  // D15
		if (waiting) { return SubmitResult::Busy; }
		// A repair or an install request waits for a checkpoint or image in flight, and for a
		// delivered range: the capture predates it, and the request stops delivery.
		if ((std::holds_alternative<Repair>(event) || std::holds_alternative<RequestInstall>(event)) && (checkpoint_ || delivered_)) { return SubmitResult::Busy; }
		try {
			// A proposal pays into the staged batch, not the event's pack: the batch's one permit
			// grows to hold it, and its first proposal reserves the batch's commit continuation.
			if (proposal) {
				auto staged = store_.reserve_append(kronuz::journal::AdmissionClass::Normal,
					storage_batch_size(true, true, core_->staged() + 1 + core_->noop_deferred(), checked_add(core_->staged_bytes(), proposal->command.size())));
				if (!staged) { return SubmitResult::Pressure; }
				if (!staged_continuation_) {
					staged_continuation_ = store_.reserve_append(kronuz::journal::AdmissionClass::Control, storage_batch_size(true, false));
					if (!staged_continuation_) { return SubmitResult::Pressure; }
				}
				staged_permit_ = std::move(staged);
				plan.count = 0;
			}
			std::array<std::optional<kronuz::journal::AppendReservation>, 3> acquired;
			for (std::size_t i = 0; i < plan.count; ++i) {
				acquired[i] = store_.reserve_append(plan.appends[i].kind, plan.appends[i].encoded_bytes);
				if (!acquired[i]) { return SubmitResult::Pressure; }
			}
			if (!proposal) { pack_ = std::move(acquired); pack_count_ = plan.count; pack_next_ = 0; }
			started_ |= std::holds_alternative<Start>(event);
			ingest(core_->step(std::move(event))); if (!maintenance_tick) { ++foreground_; }
			return fenced() ? SubmitResult::Fenced : SubmitResult::Accepted;
		} catch (const std::exception& error) { fail(error.what()); return SubmitResult::Fenced; }
	}
	enum class Phase { Reserved, BeginApplication, Application, SealApplication, OpenVerification, Readback, FinishVerification, AwaitVerifiedEOF, AwaitSemantic, Validated, AwaitRejection, Cutover, EncodeBundle, BeginBundle, Bundle, SealBundle, Publish, Completion };
	struct Chunk {
		// Explicit construction avoids early nested-type trait evaluation in
		// Clang/libstdc++ optional::emplace while retaining zeroed staging bytes.
		Chunk() noexcept : bytes{}, length(0), final(false), offset(0), token(0) {}
		std::array<char, 65536> bytes; std::size_t length; bool final; std::uint64_t offset; Token token;
	};
	struct Local { std::optional<CaptureMetadata> capture; };
	enum class SourcePhase { Opening, Verifying, Ready, Streaming, AwaitResult, Failed };
	struct Publication { LogBoundary boundary; std::optional<std::uint32_t> format; std::uint64_t generation; };
	struct Source {
		Source(kronuz::journal::PublishedArtifactSelection selected, NodeId destination, SnapshotKey flight, Token identity, SnapshotDescriptor image, std::uint32_t window)
			: selection(std::move(selected)), peer(destination), key(flight), token(identity), descriptor(image), buffer(std::size_t{window} * 65536), slots(window) {}
		kronuz::journal::PublishedArtifactSelection selection;
		NodeId peer; SnapshotKey key; Token token; SnapshotDescriptor descriptor;
		SourcePhase phase = SourcePhase::Opening;
		std::optional<kronuz::journal::ArtifactVerifier> verifier;
		std::optional<kronuz::journal::ArtifactReader> reader;
		// A ring of read-ahead chunks: `head` is the oldest unacknowledged, `ready` are read.
		struct Slot { Token view = 0; std::uint64_t offset = 0; std::size_t count = 0; bool final = false; };
		std::vector<char> buffer; std::vector<Slot> slots;
		std::size_t head = 0, ready = 0; std::uint64_t offset = 0, read = 0; bool read_final = false;
		std::span<char> chunk(std::size_t slot) { return {buffer.data() + slot * 65536, 65536}; }
		std::size_t tail() const noexcept { return (head + ready) % slots.size(); }
		bool full() const noexcept { return ready == slots.size() || read_final; }
	};
	struct Incoming {
		explicit Incoming(SnapshotContext value) : context(std::move(value)) {}
		SnapshotContext context;
		std::optional<kronuz::journal::ArtifactVerifier> verifier;
		std::optional<kronuz::journal::ArtifactReader> reader;
		Token eof = 0; bool view = false, requested = false, admitted = false;
		std::optional<kronuz::journal::AppendReservation> cutover_permit;
		std::optional<ActivateInstall> activation;
	};
	struct Checkpoint {
		Checkpoint(kronuz::journal::ReplacementId id, Token identity, std::uint64_t cap, std::uint64_t bundle_capacity)
			: replacement(std::move(id)), token(identity), application_cap(cap), bundle_cap(bundle_capacity) {}
		kronuz::journal::ReplacementId replacement;
		Token token, persistence_token = 0;
		std::uint64_t application_cap, bundle_cap, offered_bytes = 0, sequence = 0;
		Phase phase = Phase::Reserved;
		std::variant<Local, Incoming> mode;
		std::optional<Chunk> chunk;
		std::optional<kronuz::journal::ArtifactDescriptor> application;
		std::optional<Core::FrozenCheckpoint> frozen;
		std::optional<IncrementalCheckpointEncoder<Core::FrozenCheckpoint>> encoder;
		std::string bundle;
		std::size_t offset = 0;
		bool final_offered = false;
		std::optional<SnapshotReason> cancel_reason;
		std::uint64_t moved = 0;  // steps completed: snapshot_position
	};
	Checkpoint& checkpoint(const CheckpointId& id) {
		if (fenced()) { throw std::logic_error("worker fenced"); }
		if (id.owner_ != checkpoint_owner_ || !checkpoint_ || id.token_ != checkpoint_->token || !std::holds_alternative<Local>(checkpoint_->mode)) { throw std::invalid_argument("stale or foreign checkpoint identity"); }
		return *checkpoint_;
	}
	Checkpoint* find_snapshot(const SnapshotId& id) {
		return checkpoint_ && id.owner_ == checkpoint_owner_ && id.token_ == checkpoint_->token && std::holds_alternative<Incoming>(checkpoint_->mode) ? checkpoint_.get() : nullptr;
	}
	Checkpoint& snapshot(const SnapshotId& id) {
		if (fenced()) { throw std::logic_error("worker fenced"); }
		auto operation = find_snapshot(id); if (!operation) { throw std::invalid_argument("stale or foreign snapshot identity"); } return *operation;
	}
	static bool publication_started(Phase phase) {
		return phase == Phase::EncodeBundle || phase == Phase::BeginBundle || phase == Phase::Bundle || phase == Phase::SealBundle || phase == Phase::Publish || phase == Phase::Completion;
	}
	CancelResult cancel_snapshot(const SnapshotId& id, SnapshotReason reason) {
		auto operation = find_snapshot(id); if (!operation) { return CancelResult::Stale; }
		if (publication_started(operation->phase) || std::get<Incoming>(operation->mode).admitted) { return CancelResult::TooLate; }
		if (operation->cancel_reason) { return CancelResult::Pending; }
		if (checkpoint_io_pending()) { operation->cancel_reason = reason; cutover_debt_ = false; return CancelResult::Pending; }
		try { dispose_checkpoint(reason); return CancelResult::Canceled; }
		catch (const std::exception& error) { fail(error.what()); throw; }
	}
	void dispose_checkpoint(SnapshotReason reason) {
		if (auto incoming = std::get_if<Incoming>(&checkpoint_->mode)) {
			if (snapshot_result_) { throw std::logic_error("snapshot result slot occupied"); }
			auto context = incoming->context; SnapshotId id(checkpoint_owner_, checkpoint_->token);
			store_.cancel_replacement(checkpoint_->replacement); checkpoint_.reset(); cutover_debt_ = false;
			snapshot_result_ = std::make_unique<SnapshotResult>(SnapshotResult{id, std::move(context), reason});
		} else { store_.cancel_replacement(checkpoint_->replacement); checkpoint_.reset(); cutover_debt_ = false; }
	}

	Token validation_token() {
		if (next_validation_ == std::numeric_limits<Token>::max()) { throw std::overflow_error("validation identity exhausted"); }
		return ++next_validation_;
	}
	bool installation_waiting() const noexcept {
		if (!checkpoint_ || checkpoint_->phase != Phase::Completion) { return false; }
		auto incoming = std::get_if<Incoming>(&checkpoint_->mode); return incoming && incoming->activation.has_value();
	}

	bool preparation_runnable() const noexcept {
		if (!checkpoint_ || checkpoint_->cancel_reason) { return false; }
		auto phase = checkpoint_->phase;
		if (phase == Phase::Reserved || phase == Phase::Completion || phase == Phase::AwaitVerifiedEOF || phase == Phase::AwaitSemantic || phase == Phase::Validated || phase == Phase::AwaitRejection) { return false; }
		if (phase == Phase::Application) { return checkpoint_->chunk.has_value(); }
		if (phase == Phase::Readback) { return !std::get<Incoming>(checkpoint_->mode).view; }
		if (phase == Phase::Cutover) { return !core_->busy() && output_.empty() && !application_ && !completion_ && !persist_ && pack_count_ == 0; }
		return true;
	}
	bool checkpoint_io_pending() const noexcept {
		return maintenance_io_ && checkpoint_ && maintenance_token_ == checkpoint_->token &&
			maintenance_kind_ >= MaintenanceKind::BeginApplication && maintenance_kind_ <= MaintenanceKind::Publish;
	}
	void start_maintenance_io(std::shared_ptr<kronuz::journal::IOOperation> job, MaintenanceKind kind) {
		if (!job || maintenance_io_ || io_job_) { throw std::logic_error("storage quantum already occupied"); }
		maintenance_kind_ = kind;
		maintenance_token_ = kind == MaintenanceKind::Reclaim ? 0 : kind >= MaintenanceKind::SourceOpen ? source_->token : checkpoint_->token;
		maintenance_io_ = std::move(job); io_dispatched_ = false;
	}
	void application_sealed(kronuz::journal::ArtifactDescriptor descriptor) {
		auto& operation = *checkpoint_; operation.application = descriptor;
		if (auto incoming = std::get_if<Incoming>(&operation.mode)) {
			const auto& expected = incoming->context.descriptor;
			if (descriptor.length != expected.application_bytes || descriptor.checksum != expected.application_crc32c) {
				cancel_snapshot(SnapshotId(checkpoint_owner_, operation.token), SnapshotReason::InvalidImage); return;
			}
			operation.phase = Phase::OpenVerification;
		} else if (from_capture_) {
			// A founding's bundle is the capture's state, which no Core step changes: encoded whole.
			operation.bundle = encode_checkpoint(from_capture_->state, capture_sequence, descriptor, limits_, snapshot_limits_ ? std::optional<std::uint32_t>{snapshot_limits_->application_format} : std::nullopt, scheduling_.retained);
			operation.phase = Phase::BeginBundle;
		} else { operation.phase = Phase::Cutover; cutover_debt_ = true; }
	}
	void finish_maintenance_io() {
		using namespace kronuz::journal;
		auto job = maintenance_io_; auto kind = maintenance_kind_; auto token = maintenance_token_;
		// Observe the original outcome even when its consumer canceled or became stale.
		if (kind == MaintenanceKind::Reclaim) { reclaimed_ |= std::static_pointer_cast<StoreReclaim>(job)->result().complete; }
		else if (kind == MaintenanceKind::Publish) { std::static_pointer_cast<StorePublication>(job)->result(); }
		else if (kind == MaintenanceKind::OpenVerification || kind == MaintenanceKind::SourceOpen) { std::static_pointer_cast<ArtifactOpen>(job)->result(); }
		else if (kind == MaintenanceKind::Readback || kind == MaintenanceKind::SourceVerify || kind == MaintenanceKind::SourceRead) { std::static_pointer_cast<ArtifactRead>(job)->result(); }
		else { std::static_pointer_cast<StoreArtifactOperation>(job)->result(); }
		maintenance_io_.reset(); io_dispatched_ = false;
		if (kind >= MaintenanceKind::SourceOpen) {
			if (source_ && source_->token == token && !closing_ && source_->phase != SourcePhase::Failed) {
				auto& source = *source_;
				if (kind == MaintenanceKind::SourceOpen) { source.verifier.emplace(std::static_pointer_cast<ArtifactOpen>(job)->take_verifier()); source.phase = SourcePhase::Verifying; }
				else if (kind == MaintenanceKind::SourceVerify) { source.verifier->finish_read_next(std::static_pointer_cast<ArtifactRead>(job)); source_progressed(); }
				else {
					auto bytes = std::static_pointer_cast<ArtifactRead>(job)->result(); auto slot = source.tail(); std::copy(bytes.begin(), bytes.end(), source.chunk(slot).begin());
					if (next_source_chunk_ == std::numeric_limits<Token>::max()) { throw std::length_error("source chunk identity exhausted"); }
					source.slots[slot] = {++next_source_chunk_, source.read, bytes.size(), false}; source.read += bytes.size(); ++source.ready;
				}
			}
		} else if (kind != MaintenanceKind::Reclaim && checkpoint_ && checkpoint_->token == token) {
			if (checkpoint_->cancel_reason) { dispose_checkpoint(*checkpoint_->cancel_reason); }
			else {
				auto& operation = *checkpoint_;
				switch (kind) {
				case MaintenanceKind::BeginApplication: operation.phase = Phase::Application; break;
				case MaintenanceKind::Application: if (operation.chunk->final) { operation.phase = Phase::SealApplication; } operation.chunk.reset(); break;
				case MaintenanceKind::SealApplication: application_sealed(std::static_pointer_cast<StoreArtifactOperation>(job)->descriptor()); break;
				case MaintenanceKind::OpenVerification: {
					auto& incoming = std::get<Incoming>(operation.mode); incoming.verifier.emplace(std::static_pointer_cast<ArtifactOpen>(job)->take_verifier()); operation.phase = operation.application_cap ? Phase::Readback : Phase::FinishVerification; break;
				}
				case MaintenanceKind::Readback: {
					auto& incoming = std::get<Incoming>(operation.mode); auto read = std::static_pointer_cast<ArtifactRead>(job); auto bytes = read->result(); operation.chunk.emplace(); auto& chunk = *operation.chunk;
					chunk.offset = incoming.verifier->offset(); chunk.length = incoming.verifier->finish_read_next(read); std::copy(bytes.begin(), bytes.end(), chunk.bytes.begin()); chunk.token = validation_token(); incoming.view = true; break;
				}
				case MaintenanceKind::BeginBundle: operation.phase = Phase::Bundle; break;
				case MaintenanceKind::Bundle: operation.offset += maintenance_bytes_; operation.bundle.clear(); if (!operation.encoder || operation.encoder->done()) { operation.phase = Phase::SealBundle; } break;
				case MaintenanceKind::SealBundle: operation.bundle.clear(); operation.encoder.reset(); operation.phase = Phase::Publish; break;
				case MaintenanceKind::Publish:
					if (from_capture_) { founded(); break; }
					if (completion_) { throw std::logic_error("checkpoint completion slot occupied"); }
					completion_ = Persisted{operation.persistence_token}; operation.phase = Phase::Completion; break;
				default: throw std::logic_error("unknown maintenance continuation");
				}
				advance_install();
			}
		}
		foreground_ = 0; timer_blocked_ = maintenance_owed_timer_; timer_due_ = true;
	}
	void maintenance() {
		capture_funding_pressure_ = false;
		auto owed_timer = timer_due_;
		for (unsigned attempt = 0; attempt < 3; ++attempt) {
			auto kind = maintenance_next_; maintenance_next_ = (maintenance_next_ + 1) % 3;
			if (kind == 0) { if (scheduling_.async_storage) { start_maintenance_io(store_.begin_reclaim(1), MaintenanceKind::Reclaim); } else { reclaimed_ |= store_.reclaim_step(scheduling_.scan_entries).complete; } break; }
			if (kind == 1 && preparation_runnable()) { prepare_one(); break; }
			if (kind == 2 && source_runnable()) { source_one(); break; }
		}
		if (maintenance_io_) { maintenance_owed_timer_ = owed_timer; return; }
		foreground_ = 0; // Cutover debt is independent of this fairness counter.
		timer_blocked_ = owed_timer; timer_due_ = true;
	}
	void refresh_source() {
		if (source_ && (!core_ || !core_->snapshot_active(source_->peer, source_->key))) { source_.reset(); }
	}
	bool source_runnable() const {
		if (!snapshot_limits_ || !core_ || core_->role() != Role::Leader) { return false; }
		if (source_) {
			if (source_->phase == SourcePhase::AwaitResult || (source_->phase == SourcePhase::Streaming && source_->full())) { return false; }
			if (source_->phase == SourcePhase::Ready || source_->phase == SourcePhase::Failed) { return !core_->busy() && output_.empty() && !completion_ && !persist_ && !application_ && !cutover_debt_; }
			return true;
		}
		if (core_->busy() || !output_.empty() || completion_ || persist_ || application_ || cutover_debt_) { return false; }
		for (auto peer : core_->peers()) { if (core_->awaiting_snapshot(peer)) { return true; } }
		return false;
	}
	// A chunk of the source's image verified here or acknowledged by its peer, or its peer's
	// install moved: its flight progressed.
	void source_progressed() {
		if (core_->snapshot_active(source_->peer, source_->key)) { ingest(core_->step(SnapshotProgress{source_->peer, source_->key})); }
	}
	void source_one() {
		refresh_source();
		if (!source_) {
			const auto peers = core_->peers();
			for (std::size_t checked = 0; checked < peers.size(); ++checked) {
				auto peer = peers[source_next_ % peers.size()]; source_next_ = (source_next_ + 1) % peers.size(); auto key = core_->awaiting_snapshot(peer); if (!key) { continue; }
				if (core_->busy() || !output_.empty() || completion_ || persist_ || application_ || cutover_debt_) { return; }
				auto selected = store_.select_published_dependency(0);
				if (!published_ || !published_->format || *published_->format != snapshot_limits_->application_format || published_->boundary != key->boundary || core_->base_boundary() != key->boundary || !selected || selected->generation() != published_->generation || selected->descriptor().length > snapshot_limits_->application_bytes) { ingest(core_->step(SnapshotTransferFailed{peer, *key})); return; }
				if (next_source_ == std::numeric_limits<Token>::max()) { throw std::length_error("source identity exhausted"); }
				const auto& artifact = selected->descriptor(); SnapshotDescriptor descriptor{configuration_.cluster, configuration_.configuration, *published_->format, key->boundary.index, key->boundary.term, artifact.length, artifact.checksum, core_->snapshot_membership(peer)};
				source_ = std::make_unique<Source>(std::move(*selected), peer, *key, ++next_source_, descriptor, snapshot_limits_->window); return;
			}
			return;
		}
		auto& source = *source_;
		if (source.phase == SourcePhase::Opening) {
			if (scheduling_.async_storage) {
				auto job = store_.begin_published_open(source.selection);
				if (job) { start_maintenance_io(*job, MaintenanceKind::SourceOpen); } else { source.phase = SourcePhase::Failed; }
				return;
			}
			source.verifier = store_.begin_published_verification(source.selection);
			if (source.verifier) { source.phase = SourcePhase::Verifying; } else { source.phase = SourcePhase::Failed; }
		} else if (source.phase == SourcePhase::Verifying) {
			if (source.verifier->offset() < source.descriptor.application_bytes) { if (scheduling_.async_storage) { start_maintenance_io(source.verifier->begin_read_next(65536), MaintenanceKind::SourceVerify); } else { source.verifier->read_next(source.chunk(0)); source_progressed(); } }
			else { source.reader.emplace(std::move(*source.verifier).finish()); source.verifier.reset(); source.phase = SourcePhase::Ready; }
		} else if (source.phase == SourcePhase::Ready || source.phase == SourcePhase::Failed) {
			if (core_->busy() || !output_.empty() || completion_ || persist_ || application_ || cutover_debt_) { return; }
			if (source.phase == SourcePhase::Failed || source.selection.generation() != store_.frontier().generation || core_->base_boundary() != source.key.boundary) { auto peer = source.peer; auto key = source.key; source_.reset(); ingest(core_->step(SnapshotTransferFailed{peer, key})); }
			else { source.phase = SourcePhase::Streaming; ingest(core_->step(SnapshotSourceReady{source.peer, source.key})); refresh_source(); }
		} else if (source.phase == SourcePhase::Streaming && !source.full()) {
			if (!core_->snapshot_sending(source.peer, source.key)) { return; }
			if (next_source_chunk_ == std::numeric_limits<Token>::max()) { throw std::length_error("source chunk identity exhausted"); }
			auto final = source.read == source.descriptor.application_bytes; auto length = static_cast<std::size_t>(std::min<std::uint64_t>(65536, source.descriptor.application_bytes - source.read));
			if (scheduling_.async_storage && !final) { start_maintenance_io(source.reader->begin_read_at(source.read, length), MaintenanceKind::SourceRead); return; }
			auto slot = source.tail(); auto count = final ? 0 : source.reader->read_at(source.read, source.chunk(slot).first(length));
			source.slots[slot] = {++next_source_chunk_, source.read, count, final}; source.read += count; source.read_final = final; ++source.ready;
		}
	}
	bool fund_capture(Checkpoint& operation, std::optional<RetainedUsage> usage) {
		if (!usage) { return true; } // Rejections require no capture funding.
		auto required = checkpoint_detail::encoded_bound(*usage);
		if (required <= operation.bundle_cap) { return true; }
		if (!store_.grow_replacement(operation.replacement, required)) {
			capture_funding_pressure_ = true; cutover_debt_ = false; return false;
		}
		operation.bundle_cap = required;
		return true;
	}
	// The one writer of the checkpoint's position: each storage step it completes, done here or
	// at its IO's completion.
	void advance_install() noexcept { if (checkpoint_) { ++checkpoint_->moved; } }
	// One step of the checkpoint: done here, it moves the install; handed to IO, its completion does.
	void prepare_one() { if (prepare_step()) { advance_install(); } }
	bool prepare_step() {
		auto& operation = *checkpoint_;
		using kronuz::journal::ArtifactPart;
		switch (operation.phase) {
		case Phase::BeginApplication:
			if (scheduling_.async_storage) { start_maintenance_io(store_.begin_artifact_operation(operation.replacement, ArtifactPart::Application), MaintenanceKind::BeginApplication); return false; }
			store_.begin_artifact(operation.replacement, ArtifactPart::Application); operation.phase = Phase::Application; break;
		case Phase::Application: {
			auto& chunk = *operation.chunk;
			if (scheduling_.async_storage) { start_maintenance_io(store_.begin_write_chunk(operation.replacement, std::string_view(chunk.bytes.data(), chunk.length)), MaintenanceKind::Application); return false; }
			store_.write_chunk(operation.replacement, std::string_view(chunk.bytes.data(), chunk.length));
			if (chunk.final) { operation.phase = Phase::SealApplication; }
			operation.chunk.reset(); break;
		}
		case Phase::SealApplication:
			if (scheduling_.async_storage) { start_maintenance_io(store_.begin_finish_artifact(operation.replacement), MaintenanceKind::SealApplication); return false; }
			application_sealed(store_.finish_artifact(operation.replacement)); break;
		case Phase::OpenVerification: {
			auto& incoming = std::get<Incoming>(operation.mode);
			if (scheduling_.async_storage) { auto job = store_.begin_verification_open(operation.replacement, ArtifactPart::Application); if (job) { start_maintenance_io(*job, MaintenanceKind::OpenVerification); } return false; }
			incoming.verifier = store_.begin_artifact_verification(operation.replacement, ArtifactPart::Application);
			if (!incoming.verifier) { return false; }
			operation.phase = operation.application_cap ? Phase::Readback : Phase::FinishVerification; break;
		}
		case Phase::Readback: {
			auto& incoming = std::get<Incoming>(operation.mode);
			if (scheduling_.async_storage) { start_maintenance_io(incoming.verifier->begin_read_next(65536), MaintenanceKind::Readback); return false; }
			operation.chunk.emplace(); auto& chunk = *operation.chunk;
			chunk.offset = incoming.verifier->offset(); chunk.length = incoming.verifier->read_next(chunk.bytes); chunk.token = validation_token(); incoming.view = true; break;
		}
		case Phase::FinishVerification: {
			auto& incoming = std::get<Incoming>(operation.mode);
			incoming.reader.emplace(std::move(*incoming.verifier).finish()); incoming.verifier.reset(); operation.chunk.emplace();
			auto& chunk = *operation.chunk; chunk.offset = operation.application_cap; chunk.final = true; chunk.token = validation_token();
			incoming.view = true; operation.phase = Phase::AwaitVerifiedEOF; break;
		}
		case Phase::Cutover: {
			if (auto incoming = std::get_if<Incoming>(&operation.mode)) {
				auto context = incoming->context;
				InstallPrepared request{context.request, operation.token, context.authenticated_peer, context.leader_term,
					configuration_.cluster, configuration_.configuration, {context.descriptor.through, context.descriptor.term}, context.descriptor.membership};
				if (!fund_capture(operation, core_->capture_usage(request))) { return false; }
				cutover_debt_ = true;
				if (!incoming->cutover_permit || pack_count_) { throw std::logic_error("installation cutover lacks dedicated control permit"); }
				pack_[0] = std::move(incoming->cutover_permit); incoming->cutover_permit.reset(); pack_count_ = 1; pack_next_ = 0;
				ingest_capture(core_->step_capture(std::move(request)));
				break;
			}
			auto capture = *std::get<Local>(operation.mode).capture;
			LocalCheckpoint request{capture.request, operation.token, capture.through, capture.term, configuration_.cluster, configuration_.configuration, capture.epoch};
			if (!fund_capture(operation, core_->capture_usage(request))) { return false; }
			cutover_debt_ = true;
			ingest_capture(core_->step_capture(std::move(request)));
			if (fenced()) { break; }
			if (!core_->busy()) { store_.cancel_replacement(operation.replacement); checkpoint_.reset(); cutover_debt_ = false; }
			break;
		}
		case Phase::EncodeBundle:
			if (!operation.frozen) { throw std::logic_error("checkpoint lacks frozen capture"); }
			operation.encoder.emplace(std::move(*operation.frozen), operation.sequence, *operation.application, limits_, std::holds_alternative<Incoming>(operation.mode) ? std::optional<std::uint32_t>{std::get<Incoming>(operation.mode).context.descriptor.application_format} : (snapshot_limits_ ? std::optional<std::uint32_t>{snapshot_limits_->application_format} : std::nullopt), scheduling_.retained);
			operation.frozen.reset(); operation.phase = Phase::BeginBundle; break;
		case Phase::BeginBundle:
			if (scheduling_.async_storage) { start_maintenance_io(store_.begin_artifact_operation(operation.replacement, ArtifactPart::Bundle), MaintenanceKind::BeginBundle); return false; }
			store_.begin_artifact(operation.replacement, ArtifactPart::Bundle); operation.phase = Phase::Bundle; break;
		case Phase::Bundle: {
			if (from_capture_) {  // encoded whole at the application's seal, within one chunk
				if (operation.bundle.empty() || operation.bundle.size() > 65536) { throw std::logic_error("founding bundle not one chunk"); }
				maintenance_bytes_ = operation.bundle.size(); start_maintenance_io(store_.begin_write_chunk(operation.replacement, std::string_view(operation.bundle)), MaintenanceKind::Bundle); return false;
			}
			if (!operation.encoder || !operation.bundle.empty()) { throw std::logic_error("checkpoint encoding slot occupied"); }
			std::array<char, 65536> bytes{};
			auto count = operation.encoder->next(bytes, 256);
			if (!count) { throw std::logic_error("checkpoint encoder made no progress"); }
			operation.bundle.assign(bytes.data(), count);
			if (scheduling_.async_storage) { maintenance_bytes_ = count; start_maintenance_io(store_.begin_write_chunk(operation.replacement, std::string_view(operation.bundle)), MaintenanceKind::Bundle); return false; }
			store_.write_chunk(operation.replacement, std::string_view(operation.bundle)); operation.offset += count;
			operation.bundle.clear(); if (operation.encoder->done()) { operation.phase = Phase::SealBundle; }
			break;
		}
		case Phase::SealBundle:
			if (scheduling_.async_storage) { start_maintenance_io(store_.begin_finish_artifact(operation.replacement), MaintenanceKind::SealBundle); return false; }
			store_.finish_artifact(operation.replacement); operation.bundle.clear(); operation.encoder.reset(); operation.phase = Phase::Publish; break;
		case Phase::Publish:
			if (completion_) { throw std::logic_error("checkpoint completion slot occupied"); }
			if (scheduling_.async_storage) { start_maintenance_io(store_.begin_publication(operation.replacement, operation.sequence), MaintenanceKind::Publish); return false; }
			store_.publish(operation.replacement, operation.sequence); completion_ = Persisted{operation.persistence_token}; operation.phase = Phase::Completion; break;
		default: throw std::logic_error("checkpoint preparation phase not runnable");
		}
		return true;
	}
	static std::size_t checked_add(std::size_t left, std::size_t right) {
		if (right > std::numeric_limits<std::size_t>::max() - left) { throw std::length_error("worker bound overflow"); }
		return left + right;
	}
	static std::size_t checked_multiply(std::size_t left, std::size_t right) {
		if (left && right > std::numeric_limits<std::size_t>::max() / left) { throw std::length_error("worker bound overflow"); }
		return left * right;
	}
	static std::size_t batch_limit(const FixedConfiguration& configuration, Limits limits, const WorkerLimits& scheduling = {}) {
		retained_detail::validate_policy(scheduling.retained, limits);
		if (scheduling.follower_batch_entries > scheduling.retained.batch_entries ||
			scheduling.follower_batch_bytes > scheduling.retained.batch_bytes) { throw std::invalid_argument("follower batching exceeds retained resources"); }
		if (configuration.voters.size() > 31) { throw std::invalid_argument("invalid founding voters"); }
		return std::max(storage_detail::maximum_initialization_size,
			storage_batch_size(true, true, scheduling.retained.batch_entries, scheduling.retained.batch_bytes));
	}
	static std::uint64_t artifact_limit(std::optional<SnapshotLimits> limits) {
		// 256 chunks bounds a transfer's read-ahead at 16 MiB.
		if (limits && (!limits->window || limits->window > 256)) { throw std::invalid_argument("invalid snapshot window"); }
		return std::max(std::uint64_t{512ull * 1024 * 1024}, limits ? limits->application_bytes : 0);
	}
	bool maintenance_due() const noexcept { return foreground_ >= scheduling_.foreground_burst; }
	// The Worker cannot step an event now: a proposal waits for Core's staged batch to take it (even
	// while a persistence is out: docs/DRIVER.md, Pipelined proposals), any other event for the
	// Core's slot; maintenance owed holds all but a maintenance Tick.
	bool waits(const Propose* proposal, bool maintenance_tick) const noexcept {
		return !ready() || !output_.empty() || ((maintenance_due() || timer_blocked_) && !maintenance_tick) || cutover_debt_ || completion_ || application_ ||
			(proposal ? !core_->takes(proposal->command.size()) : core_->busy());
	}
	void unopened() const { if (core_ || from_capture_ || failed_) { throw std::logic_error("worker already opened or fenced"); } }
	void release_pack() { for (auto& permit : pack_) { permit.reset(); } pack_count_ = pack_next_ = 0; }
	void release_permits() { release_pack(); staged_permit_.reset(); staged_continuation_.reset(); persist_permit_.reset(); }
	void ingest_capture(Core::CapturedActions result) {
		ingest(std::move(result.actions));
		if (result.capture) {
			if (!checkpoint_ || checkpoint_->phase != Phase::EncodeBundle || checkpoint_->persistence_token != result.capture->token()) {
				throw std::logic_error("frozen capture persistence identity mismatch");
			}
			checkpoint_->frozen = std::move(result.capture);
		}
	}
	void ingest(Actions actions) {
		std::size_t payload = 0, entries = 0;
		if (actions.size() > output_count_) { throw std::length_error("worker action count bound"); }
		for (const auto& action : actions) {
			auto count_entries = [&](const auto& values) {
				entries = checked_add(entries, values.size());
				for (const auto& entry : values) { payload = checked_add(payload, entry.payload.size()); }
			};
			if (auto value = std::get_if<Persist>(&action)) { if (value->batch.log) { count_entries(value->batch.log->entries); } }
			else if (auto value = std::get_if<Committed>(&action)) { count_entries(value->entries); }
			else if (auto value = std::get_if<Send>(&action)) { if (auto append = std::get_if<AppendRequest>(&value->message)) { count_entries(append->entries); } }
			else if (auto value = std::get_if<PersistCheckpoint>(&action)) { count_entries(value->state.entries); }
			else if (auto value = std::get_if<PersistInstall>(&action)) { count_entries(value->state.entries); }
		}
		if (payload > output_payload_ || entries > output_entries_) { throw std::length_error("worker action payload bound"); }
		for (auto& action : actions) {
			if (auto value = std::get_if<Persist>(&action)) {
				// A batch that carries proposals is paid by the staged batch's permit, any other by the event's pack.
				if (persist_ || completion_) { throw std::logic_error("persistence lacks preowned reservation"); }
				if (core_->proposals_in_flight() > core_->staged()) {
					if (!staged_permit_ || !staged_continuation_) { throw std::logic_error("persistence lacks preowned reservation"); }
					persist_permit_ = std::move(staged_permit_); staged_permit_.reset();
					// The batch's commit continuation, unless the pack still holds one.
					if (pack_next_ >= pack_count_) { release_pack(); pack_[0] = std::move(staged_continuation_); pack_count_ = 1; }
					staged_continuation_.reset();
				} else {
					if (pack_next_ >= pack_count_ || !pack_[pack_next_]) { throw std::logic_error("persistence lacks preowned reservation"); }
					persist_permit_ = std::move(pack_[pack_next_]); pack_[pack_next_++].reset();
				}
				persist_ = std::move(*value);
				if (checkpoint_ && checkpoint_->phase == Phase::Cutover) {
					if (auto incoming = std::get_if<Incoming>(&checkpoint_->mode); incoming && !incoming->cutover_permit) { incoming->admitted = true; checkpoint_->phase = Phase::AwaitRejection; }
				}
			} else if (auto value = std::get_if<Fenced>(&action)) { fail(value->reason); }
			else if (auto value = std::get_if<PersistInstall>(&action)) {
				if (!checkpoint_ || !std::holds_alternative<Incoming>(checkpoint_->mode) || checkpoint_->phase != Phase::Cutover || value->prepared != checkpoint_->token) { throw std::logic_error("installation lacks owned replacement"); }
				std::get<Incoming>(checkpoint_->mode).admitted = true;
				checkpoint_->sequence = store_.frontier().sequence; checkpoint_->persistence_token = value->token;
				checkpoint_->phase = Phase::EncodeBundle; release_pack();
			}
			else if (auto value = std::get_if<ActivateInstall>(&action)) {
				if (!checkpoint_ || !std::holds_alternative<Incoming>(checkpoint_->mode) || checkpoint_->phase != Phase::Completion || value->prepared != checkpoint_->token || value->token != checkpoint_->persistence_token || value->boundary.index != std::get<Incoming>(checkpoint_->mode).context.descriptor.through || value->boundary.term != std::get<Incoming>(checkpoint_->mode).context.descriptor.term) { throw std::logic_error("activation lacks published image"); }
				auto& incoming = std::get<Incoming>(checkpoint_->mode); if (incoming.activation) { throw std::logic_error("activation slot occupied"); } incoming.activation = *value;
			}
			else if (auto value = std::get_if<InstallRejected>(&action)) {
				finish_snapshot(value->request, value->prepared, SnapshotReason::Rejected, value->reason);
			}
			else if (auto value = std::get_if<InstallCompleted>(&action)) {
				if (!checkpoint_ || !std::holds_alternative<Incoming>(checkpoint_->mode) || checkpoint_->phase != Phase::Completion || !std::get<Incoming>(checkpoint_->mode).activation || value->boundary.index != std::get<Incoming>(checkpoint_->mode).context.descriptor.through || value->boundary.term != std::get<Incoming>(checkpoint_->mode).context.descriptor.term) { throw std::logic_error("installation completion boundary mismatch"); }
				finish_snapshot(value->request, value->prepared, SnapshotReason::Installed);
			}
			else if (auto value = std::get_if<PersistCheckpoint>(&action)) {
				if (!checkpoint_ || !std::holds_alternative<Local>(checkpoint_->mode) || checkpoint_->phase != Phase::Cutover || value->capture != checkpoint_->token) { throw std::logic_error("checkpoint lacks owned replacement"); }
				checkpoint_->sequence = store_.frontier().sequence; checkpoint_->persistence_token = value->token;
				checkpoint_->phase = Phase::EncodeBundle;
			}
			else {
				if (!output_.empty()) { throw std::logic_error("worker output batch occupied"); }
				// Build the one output batch below after validating all actions.
			}
		}
		Actions external;
		for (auto& action : actions) {
			if (!std::holds_alternative<Persist>(action) && !std::holds_alternative<PersistCheckpoint>(action) && !std::holds_alternative<Fenced>(action) && !std::holds_alternative<PersistInstall>(action) && !std::holds_alternative<ActivateInstall>(action) && !std::holds_alternative<InstallRejected>(action) && !std::holds_alternative<InstallCompleted>(action)) { external.push_back(std::move(action)); }
		}
		if (!external.empty()) { output_ = std::move(external); }
		if (!core_->busy()) { release_pack(); }
		if (!core_->staged()) { staged_permit_.reset(); staged_continuation_.reset(); }  // held only while Core stages a proposal
		refresh_source();
	}
	void finish_snapshot(RequestId request, Token prepared, SnapshotReason reason, std::optional<InstallRejectReason> rejection = {}) {
		if (!checkpoint_ || !std::holds_alternative<Incoming>(checkpoint_->mode) || checkpoint_->token != prepared || snapshot_result_) { throw std::logic_error("snapshot terminal correlation mismatch"); }
		auto context = std::get<Incoming>(checkpoint_->mode).context;
		if (reason == SnapshotReason::Installed) { published_ = Publication{{context.descriptor.through, context.descriptor.term}, context.descriptor.application_format, store_.frontier().generation}; }
		if (context.request != request) { throw std::logic_error("snapshot request correlation mismatch"); }
		SnapshotId id(checkpoint_owner_, prepared);
		if (reason != SnapshotReason::Installed) { store_.cancel_replacement(checkpoint_->replacement); }
		checkpoint_.reset(); cutover_debt_ = false; release_pack();
		snapshot_result_ = std::make_unique<SnapshotResult>(SnapshotResult{id, std::move(context), reason, rejection, core_->durable_hard_state().term});
	}

	void fail(std::string reason) {
		if (closing_) {
			failed_ = true; store_.fence_storage(); terminal_ = Fenced{std::move(reason)};
			return;
		}
		if (failed_) { return; } failed_ = true;
		store_.fence_storage(); if (core_) { core_->step(StorageFault{reason}); }
		io_job_.reset(); maintenance_io_.reset(); io_persist_token_.reset(); io_dispatched_ = false;
		persist_.reset(); completion_.reset(); application_.reset(); activation_completion_.reset(); checkpoint_.reset(); source_.reset(); published_.reset(); pending_publication_.reset(); release_permits(); terminal_ = Fenced{std::move(reason)};
	}
	FixedConfiguration configuration_;
	std::unique_ptr<Membership> founding_;  // before create: the founding roles, off the idle object
	// create_from_capture's capture and the state it founds, until its record is durable.
	struct CaptureFounding { CaptureMetadata capture; RecoveredState state; };
	std::unique_ptr<CaptureFounding> from_capture_;
	// A founding's checkpoint covers storage sequence 1, as a created group's first batch is 1.
	static constexpr std::uint64_t capture_sequence = 1;
	Limits limits_;
	Timing timing_;
	WorkerLimits scheduling_;
	std::optional<SnapshotLimits> snapshot_limits_;
	kronuz::journal::Store store_;
	kronuz::journal::StorageResources replacement_pool_{};
	std::unique_ptr<Core> core_;
	std::uint32_t write_version_ = membership_version;
	std::string initialization_;
	std::uint64_t log_sequence_ = 0;  // the last record that changed the log: the founding record or a log batch
	bool options_founded_ = false;  // the log's founding record is the options' own (options_record): a close may supersede it
	std::array<std::optional<kronuz::journal::AppendReservation>, 3> pack_;
	// The staged proposals' batch, sized for all of them, and its commit continuation; the batch persist_ writes.
	std::optional<kronuz::journal::AppendReservation> staged_permit_, staged_continuation_, persist_permit_;
	std::size_t pack_count_ = 0, pack_next_ = 0, foreground_ = 0, output_count_ = 0, output_payload_ = 0, output_entries_ = 0;
	std::shared_ptr<kronuz::journal::StoreAppend> io_job_;
	std::optional<Token> io_persist_token_;
	std::shared_ptr<kronuz::journal::IOOperation> maintenance_io_;
	MaintenanceKind maintenance_kind_ = MaintenanceKind::Reclaim;
	Token maintenance_token_ = 0;
	std::size_t maintenance_bytes_ = 0;
	bool maintenance_owed_timer_ = false;
	bool io_dispatched_ = false;
	std::optional<Persist> persist_;
	std::optional<Persisted> completion_;
	std::optional<Applied> application_;
	std::vector<Receive> held_;  // frames received but not yet stepped, one per sender (hold)
	std::size_t held_bytes_ = 0, held_entries_ = 0;  // D15: the held chain's
	std::optional<InstallActivated> activation_completion_;
	std::optional<Fenced> terminal_;
	std::shared_ptr<char> checkpoint_owner_ = std::make_shared<char>();
	std::unique_ptr<Checkpoint> checkpoint_;
	Token next_checkpoint_ = 0;
	Token next_validation_ = 0;
	std::unique_ptr<SnapshotResult> snapshot_result_;  // rare state off the idle object
	Actions output_;
	Index delivered_ = 0;
	std::optional<Publication> published_, pending_publication_;
	std::shared_ptr<char> source_owner_ = std::make_shared<char>();
	std::unique_ptr<Source> source_;
	Token next_source_ = 0, next_source_chunk_ = 0;
	std::size_t source_next_ = 0; unsigned maintenance_next_ = 1;
	bool failed_ = false, capture_funding_pressure_ = false, cutover_debt_ = false, timer_due_ = true, timer_blocked_ = false, closing_ = false, store_closed_ = false;
	bool started_ = false;    // a Start was admitted
	bool ballot_close_ = false;  // at retirement: the close supersedes the ballot batches (closes_over_ballot)
	bool close_deferred_ = false;  // close_store stages its table record (Close::deferred)
	bool reclaimed_ = false;  // a reclaim pass completed: before Start, every file was examined
};

} // namespace kronuz::consensus
