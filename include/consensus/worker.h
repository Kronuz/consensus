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
		Limits limits = {}, Timing timing = {}, WorkerLimits scheduling = {}, std::optional<SnapshotLimits> snapshots = {});
	Worker(std::shared_ptr<kronuz::journal::IO> io, FixedConfiguration configuration, kronuz::journal::AdmissionLimits admission,
		Limits limits = {}, Timing timing = {}, WorkerLimits scheduling = {}, std::optional<SnapshotLimits> snapshots = {});
	// D11: the group is one of a journal host's (journal/host.h): its batches and checkpoint
	// records go to its loop's turn log, so its appends and publications are asynchronous and
	// complete at turn barriers; its artifacts are its own names in the host's directory.
	Worker(kronuz::journal::Host& host, std::uint64_t group, FixedConfiguration configuration,
		kronuz::journal::AdmissionLimits admission, Limits limits = {}, Timing timing = {}, WorkerLimits scheduling = {}, std::optional<SnapshotLimits> snapshots = {});
	Worker(const Worker&) = delete;
	Worker& operator=(const Worker&) = delete;
	// The pack the control pool must fund (AdmissionLimits::control_pool): a campaigning Tick's
	// appends (ballot, NoOp, commit), each at journal's append footprint, whose manifest bound is
	// an owned manifest's (journal's docs/mechanisms/clean-close.md), and at least the logical
	// bytes of an append carrying rpc_entries.
	static kronuz::journal::StorageResources continuation_pack(const Limits& limits, const RetainedStatePolicy& retained);
	// Before create or recover: the founding membership's roles (D9), when a founding member
	// is not a voter. A configuration with no voters is a joiner (D5).
	void found(Membership founding);
	void create(kronuz::journal::Identity identity);
	// Founds the group from a capture (docs/DRIVER.md, Create from a capture): its first record is
	// the checkpoint of the capture's chunks, published at storage sequence 1 with base (through,
	// the capture's term) and hard state {term, no vote, commit through}, epoch 0. The chunks go
	// through offer_application_chunk once capture_checkpoint() names the checkpoint; the Worker
	// is ready once that record is durable. Refusals change nothing on disk.
	void create_from_capture(kronuz::journal::Identity identity, CaptureMetadata capture, Term term);
	// The founding checkpoint the capture's chunks go to, once reserved.
	std::optional<CheckpointId> capture_checkpoint() const;
	// Ends a founding before its publication starts: the Worker fences with `reason`, and the
	// Store's end, at close, releases the group absent (journal's group-lifetime.md, Founding).
	// False once the publication started, which finishes.
	bool abandon_capture(std::string reason);
	template <class Restore> void recover(Restore restore_application);
	bool ready() const noexcept { return !closing_ && core_ && initialization_.empty() && store_.accounting().has_value() && !fenced(); }
	// Close protocol interest, then reap accepted originals before invalidating
	// their backing capabilities. No new Store operation is started after close;
	// once drained, the Worker closes its shared Store (close_store).
	void close() noexcept { closing_ = true; }
	bool closing() const noexcept { return closing_; }
	// The mode close_store passes the Store's close: Close::now unless set; any time before then.
	void close_mode(Close mode) noexcept { close_deferred_ = mode == Close::deferred; }
	bool drained() const noexcept;
	bool fenced() const noexcept { return failed_ || store_.fenced(); }
	Role role() const noexcept { return core_ ? core_->role() : Role::Follower; }
	// The host's write-version knob, which the Core writes each Configuration entry under
	// (docs/mechanisms/hello.md); kept across the Core's reopens. Throws std::invalid_argument for
	// a version this build does not write.
	void write_version(std::uint32_t version);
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
	bool reopen(const ClosedState& closed);
	// When the Core next needs a Tick (Core::next_deadline), as Tick::now; the maximum for none.
	std::uint64_t next_deadline() const;
	// A shared store's append or publication waits for its turn's barrier, which no IO the host
	// runs completes: the host learns of it from the turn driver.
	bool awaiting_turn() const noexcept;
	// run_one has work beyond submitting a Tick: a record to persist, finished IO to take, a
	// completion to step, or maintenance that can run now. A driver steps the group again.
	bool runnable() const noexcept;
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
	std::shared_ptr<kronuz::journal::IOOperation> take_io_operation();
	void storage_operation_failed(const std::shared_ptr<kronuz::journal::IOOperation>& operation, std::string reason);
	Actions take_actions();
	void applied(Applied completion);
	// The application epoch, which a repair advances; a capture records it (CaptureMetadata).
	std::uint64_t epoch() const noexcept { return core_ ? core_->epoch() : 0; }
	// The host fences the group: a handler of its actions failed partway.
	void fence(std::string reason) { if (!fenced()) { fail(std::move(reason)); } }
	void application_failed(Index through, std::string reason);
	std::optional<CheckpointId> reserve_checkpoint(std::uint64_t application_cap);
	void attach_capture(const CheckpointId& id, CaptureMetadata capture);
	SubmitResult offer_application_chunk(const CheckpointId& id, std::string_view bytes, bool final = false);
	bool checkpoint_active(const CheckpointId& id) const noexcept;
	CancelResult cancel_checkpoint(const CheckpointId& id);

	std::optional<SnapshotId> reserve_snapshot(SnapshotContext context);
	SnapshotOffer offer_snapshot_chunk(const SnapshotId& id, std::uint64_t offset, std::string_view bytes, bool final = false);
	std::optional<ValidationView> validation_chunk() const;
	ValidationAck consume_validation(const SnapshotId& id, Token token);
	ValidationAck validation_succeeded(const SnapshotId& id, Token eof);
	bool snapshot_validated(const SnapshotId& id) const noexcept;
	// Where the incoming install stands: the storage steps it completed, counted by advance_install
	// (docs/mechanisms/snapshot-progress.md).
	std::optional<std::uint64_t> snapshot_position(const SnapshotId& id) const noexcept;
	bool snapshot_canceling(const SnapshotId& id) const noexcept;
	std::optional<SnapshotContext> snapshot_context(const SnapshotId& id) const noexcept;
	// The incoming image's verified bytes, from its verified EOF until the snapshot ends.
	kronuz::journal::ArtifactReader* snapshot_image(const SnapshotId& id);
	CancelResult reject_snapshot_validation(const SnapshotId& id) { return cancel_snapshot(id, SnapshotReason::InvalidApplication); }
	CancelResult cancel_snapshot(const SnapshotId& id) { return cancel_snapshot(id, SnapshotReason::Canceled); }
	const SnapshotResult* pending_snapshot_result() const noexcept { return snapshot_result_.get(); }
	std::uint32_t snapshot_window() const noexcept { return snapshot_limits_ ? snapshot_limits_->window : 1; }
	std::optional<SnapshotPolicy> snapshot_policy() const { return snapshot_limits_ ? std::optional<SnapshotPolicy>{{configuration_.cluster, configuration_.configuration, snapshot_limits_->application_format, snapshot_limits_->application_bytes}} : std::nullopt; }
	const FixedConfiguration& configuration() const noexcept { return configuration_; }
	const Limits& limits() const noexcept { return limits_; }
	std::optional<SnapshotResult> take_snapshot_result();
	SubmitResult request_install(const SnapshotId& id);
	std::optional<SnapshotActivation> snapshot_activation() const;
	ValidationAck snapshot_activated(const SnapshotId& id, Token token);
	ValidationAck snapshot_activation_failed(const SnapshotId& id, Token token);

	std::optional<SourceInfo> snapshot_source() const;
	// The index-th chunk read ahead past the acknowledged offset, oldest first.
	std::optional<SourceChunk> source_chunk(std::size_t index = 0) const;
	ValidationAck consume_source(const SourceId& id, Token chunk);
	// The peer reports its install moving after the final Credit: the flight progressed.
	ValidationAck source_installing(const SourceId& id);
	std::size_t snapshot_buffer_capacity() const noexcept { return (source_ ? source_->buffer.size() : 0) + (checkpoint_ ? 65536 : 0); }
	ValidationAck source_peer_failed(NodeId peer);
	ValidationAck source_failed(const SourceId& id);
	// Before Start nothing is admitted, so no maintenance falls due: a turn refused with Pressure
	// reclaims instead, until a whole pass has run. Pressure before Start is then final: the store
	// is above its control headroom (docs/mechanisms/deadlines.md).
	TurnResult run_one(Tick current_time);
private:
	TurnResult turn(Tick current_time);
private:
	// A capture's founding (create_from_capture), past the Store's census: the checkpoint's
	// reservation, the application chunks, the bundle, and the publication, whose durable turn
	// readies the group.
	TurnResult founding_step();
	// The founding's record is durable: the group opens at the capture's state, unstarted.
	void founded();
	// Holds a frame the Worker cannot step yet, one Receive per sender (docs/mechanisms/read-lease.md,
	// "The lease step"). Read leases without follower batching: any frame, its lease part stepped, so
	// its link reads on; a later one takes its place, the held one lost as on the wire. D15, while a
	// batch persists: a leader's appends that continue the held chain within the bounds, stepped as
	// one Receive; plan_event validated them.
	bool hold(Receive& receive);
	bool holds(NodeId peer) const noexcept;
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
	TurnResult submit_held();
	TurnResult retirement_turn();
	// A drained Worker hands its shared group back to the host. Its last record a checkpoint
	// covering every batch, or followed only by hard-state batches (a ballot) that its closed hard
	// state supersedes (docs/mechanisms/lazy-noop.md), the Store closes into the host's table and
	// the host keeps nothing of it; otherwise (fenced, or a log change after the checkpoint) the
	// group is released when the Store ends, its records durable in the log (journal's
	// docs/mechanisms/group-lifetime.md). A close that fails fences the Store, which then releases
	// the group as a fenced one does; the host keeps the group in doubt until it reopens
	// (journal's Host::hold refuses it).
	void close_store();
	// The batches after the checkpoint hold only hard state: the Core can close (closed_state)
	// with its log at its base, and no record that changed the log follows the checkpoint, but
	// for a founding record after a bare checkpoint that recovery rebuilds from the options.
	bool closes_over_ballot() const;
	// A created group's frontier: its first record, a checkpoint record with no checkpoint.
	static bool bare(const kronuz::journal::Frontier& frontier) noexcept;
	// The least peak journal's checkpoint_plan gives a checkpoint of this cap: two artifacts,
	// the bundle at its bound and the application at its cap (a shared group's exact peak; an
	// owned store's adds its data file's header and manifest).
	kronuz::journal::StorageResources checkpoint_floor(std::uint64_t application_cap) const;
	enum class MaintenanceKind { Reclaim, BeginApplication, Application, SealApplication, OpenVerification, Readback, BeginBundle, Bundle, SealBundle, Publish, SourceOpen, SourceVerify, SourceRead };

	std::optional<Membership> founding() const { return founding_ ? std::optional<Membership>(*founding_) : std::nullopt; }
	std::string initial_record() const { return configuration_.voters.empty() ? encode_join(configuration_) : encode_initialization(configuration_, founding()); }
	// A founding record the options alone rebuild: a voter's, with no founding roles or limits.
	bool options_record(std::string_view record) const { return !configuration_.voters.empty() && record == encode_initialization(configuration_); }
	void open_core(RecoveredState state);
	RecoveredState initial_state() const;
	// The group's largest record, an operating-limit batch or the founding record, must fit one
	// empty segment of the host's turn log; a larger one fences its group at the first append.
	void validate_turn_room(const kronuz::journal::TurnLogOptions& turns) const;
	void validate_configuration(const kronuz::journal::AdmissionLimits& admission);
	SubmitResult submit(Event event, bool maintenance_tick);
	SubmitResult submit_retained(Event& event, bool maintenance_tick);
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
		Source(kronuz::journal::PublishedArtifactSelection selected, NodeId destination, SnapshotKey flight, Token identity, SnapshotDescriptor image, std::uint32_t window);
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
		Checkpoint(kronuz::journal::ReplacementId id, Token identity, std::uint64_t cap, std::uint64_t bundle_capacity);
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
	Checkpoint& checkpoint(const CheckpointId& id);
	Checkpoint* find_snapshot(const SnapshotId& id);
	Checkpoint& snapshot(const SnapshotId& id);
	static bool publication_started(Phase phase);
	CancelResult cancel_snapshot(const SnapshotId& id, SnapshotReason reason);
	void dispose_checkpoint(SnapshotReason reason);

	Token validation_token();
	bool installation_waiting() const noexcept;

	bool preparation_runnable() const noexcept;
	bool checkpoint_io_pending() const noexcept;
	void start_maintenance_io(std::shared_ptr<kronuz::journal::IOOperation> job, MaintenanceKind kind);
	void application_sealed(kronuz::journal::ArtifactDescriptor descriptor);
	void finish_maintenance_io();
	void maintenance();
	void refresh_source();
	bool source_runnable() const;
	// A chunk of the source's image verified here or acknowledged by its peer, or its peer's
	// install moved: its flight progressed.
	void source_progressed();
	void source_one();
	bool fund_capture(Checkpoint& operation, std::optional<RetainedUsage> usage);
	// The one writer of the checkpoint's position: each storage step it completes, done here or
	// at its IO's completion.
	void advance_install() noexcept { if (checkpoint_) { ++checkpoint_->moved; } }
	// One step of the checkpoint: done here, it moves the install; handed to IO, its completion does.
	void prepare_one() { if (prepare_step()) { advance_install(); } }
	bool prepare_step();
	static std::size_t checked_add(std::size_t left, std::size_t right);
	static std::size_t checked_multiply(std::size_t left, std::size_t right);
	static std::size_t batch_limit(const FixedConfiguration& configuration, Limits limits, const WorkerLimits& scheduling = {});
	static std::uint64_t artifact_limit(std::optional<SnapshotLimits> limits);
	bool maintenance_due() const noexcept { return foreground_ >= scheduling_.foreground_burst; }
	// The Worker cannot step an event now: a proposal waits for Core's staged batch to take it (even
	// while a persistence is out: docs/DRIVER.md, Pipelined proposals), any other event for the
	// Core's slot; maintenance owed holds all but a maintenance Tick.
	bool waits(const Propose* proposal, bool maintenance_tick) const noexcept;
	void unopened() const { if (core_ || from_capture_ || failed_) { throw std::logic_error("worker already opened or fenced"); } }
	void release_pack() { for (auto& permit : pack_) { permit.reset(); } pack_count_ = pack_next_ = 0; }
	void release_permits() { release_pack(); staged_permit_.reset(); staged_continuation_.reset(); persist_permit_.reset(); }
	void ingest_capture(Core::CapturedActions result);
	void ingest(Actions actions);
	void finish_snapshot(RequestId request, Token prepared, SnapshotReason reason, std::optional<InstallRejectReason> rejection = {});

	void fail(std::string reason);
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

// The member definitions, one header per mechanism (docs/dev/splits.md).
#include "worker_open.h"
#include "worker_turn.h"
#include "worker_submit.h"
#include "worker_checkpoint.h"
#include "worker_snapshot.h"
#include "worker_source.h"
#include "worker_close.h"
