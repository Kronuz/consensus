// Worker's opening: construction, founding, creation from a capture, recovery and the configuration's checks
#pragma once

#include "worker.h"

namespace kronuz::consensus {

inline Worker::Worker(kronuz::journal::IO& io, FixedConfiguration configuration, kronuz::journal::AdmissionLimits admission,
	Limits limits, Timing timing, WorkerLimits scheduling, std::optional<SnapshotLimits> snapshots)
	: configuration_(std::move(configuration)), limits_(limits), timing_(timing), scheduling_(scheduling),
	snapshot_limits_(snapshots), store_(io, admission, batch_limit(configuration_, limits, scheduling), artifact_limit(snapshots)) {
	if (scheduling_.async_appends || scheduling_.async_storage) { throw std::invalid_argument("completion storage requires owned worker IO"); }
	validate_configuration(admission);
}

inline Worker::Worker(std::shared_ptr<kronuz::journal::IO> io, FixedConfiguration configuration, kronuz::journal::AdmissionLimits admission,
	Limits limits, Timing timing, WorkerLimits scheduling, std::optional<SnapshotLimits> snapshots)
	: configuration_(std::move(configuration)), limits_(limits), timing_(timing), scheduling_(scheduling),
	snapshot_limits_(snapshots), store_(std::move(io), admission, batch_limit(configuration_, limits, scheduling), artifact_limit(snapshots)) {
	if (scheduling_.async_storage) { scheduling_.async_appends = true; }
	validate_configuration(admission);
}

inline Worker::Worker(kronuz::journal::Host& host, std::uint64_t group, FixedConfiguration configuration,
	kronuz::journal::AdmissionLimits admission, Limits limits, Timing timing, WorkerLimits scheduling, std::optional<SnapshotLimits> snapshots)
	: configuration_(std::move(configuration)), limits_(limits), timing_(timing), scheduling_(scheduling),
	snapshot_limits_(snapshots), store_(host, group, admission, batch_limit(configuration_, limits, scheduling), artifact_limit(snapshots)) {
	scheduling_.async_appends = scheduling_.async_storage = true;
	validate_configuration(admission);
	validate_turn_room(host.driver_of(group).log().options());
}

inline void Worker::found(Membership founding) {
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

inline void Worker::create(kronuz::journal::Identity identity) {
	unopened();
	try {
		store_.create(identity); store_.inventory_step(scheduling_.scan_entries);
		// A new directory has only the bounded bootstrap names; a tiny
		// configured scan budget can require several startup slices.
		initialization_ = initial_record();
		open_core(initial_state());
	} catch (const std::exception& error) { fail(error.what()); throw; }
}

inline void Worker::create_from_capture(kronuz::journal::Identity identity, CaptureMetadata capture, Term term) {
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

inline std::optional<CheckpointId> Worker::capture_checkpoint() const {
	if (!from_capture_ || !checkpoint_ || fenced()) { return std::nullopt; }
	return CheckpointId(checkpoint_owner_, checkpoint_->token);
}

inline bool Worker::abandon_capture(std::string reason) {
	if (!from_capture_ || fenced() || (checkpoint_ && publication_started(checkpoint_->phase))) { return false; }
	fail(std::move(reason)); return true;
}

template <class Restore>
inline void Worker::recover(Restore restore_application) {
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

inline void Worker::write_version(std::uint32_t version) {
	check_write_version(version); write_version_ = version;
	if (core_) { core_->write_version(version); }
}

inline bool Worker::reopen(const ClosedState& closed) {
	if (!core_) { throw std::logic_error("reopen before create or recover"); }
	return core_->reopen(closed);
}

inline TurnResult Worker::founding_step() {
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

inline void Worker::founded() {
	const auto& capture = from_capture_->capture;
	open_core(std::move(from_capture_->state));
	published_ = Publication{{capture.through, capture.term}, snapshot_limits_ ? std::optional<std::uint32_t>{snapshot_limits_->application_format} : std::nullopt, store_.frontier().generation};
	checkpoint_.reset(); from_capture_.reset();
}

inline void Worker::open_core(RecoveredState state) {
	core_ = std::make_unique<Core>(configuration_, std::move(state), limits_, timing_, scheduling_.flow, scheduling_.retained);
	core_->write_version(write_version_);
}

inline RecoveredState Worker::initial_state() const {
	RecoveredState state{configuration_, {}, 0, 0, {}, 0};
	if (configuration_.voters.empty()) { state.membership = Membership{}; }
	else if (founding_ && !options_record(initial_record())) { state.membership = *founding_; }
	return state;
}

inline void Worker::validate_turn_room(const kronuz::journal::TurnLogOptions& turns) const {
	const auto batch = storage_batch_size(true, true, std::max(limits_.rpc_entries, scheduling_.follower_batch_entries),
		std::max(limits_.rpc_bytes, scheduling_.follower_batch_bytes));
	const auto cost = kronuz::journal::turn_log_detail::record_cost(std::max(storage_detail::maximum_initialization_size, batch));
	if (cost > kronuz::journal::turn_log_detail::turn_room(turns.segment_bytes, turns.block_bytes)) {
		throw std::invalid_argument("worker batch exceeds the host's turn room");
	}
}

inline void Worker::validate_configuration(const kronuz::journal::AdmissionLimits& admission) {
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

inline std::size_t Worker::checked_add(std::size_t left, std::size_t right) {
	if (right > std::numeric_limits<std::size_t>::max() - left) { throw std::length_error("worker bound overflow"); }
	return left + right;
}

inline std::size_t Worker::checked_multiply(std::size_t left, std::size_t right) {
	if (left && right > std::numeric_limits<std::size_t>::max() / left) { throw std::length_error("worker bound overflow"); }
	return left * right;
}

inline std::size_t Worker::batch_limit(const FixedConfiguration& configuration, Limits limits, const WorkerLimits& scheduling) {
	retained_detail::validate_policy(scheduling.retained, limits);
	if (scheduling.follower_batch_entries > scheduling.retained.batch_entries ||
		scheduling.follower_batch_bytes > scheduling.retained.batch_bytes) { throw std::invalid_argument("follower batching exceeds retained resources"); }
	if (configuration.voters.size() > 31) { throw std::invalid_argument("invalid founding voters"); }
	return std::max(storage_detail::maximum_initialization_size,
		storage_batch_size(true, true, scheduling.retained.batch_entries, scheduling.retained.batch_bytes));
}

inline std::uint64_t Worker::artifact_limit(std::optional<SnapshotLimits> limits) {
	// 256 chunks bounds a transfer's read-ahead at 16 MiB.
	if (limits && (!limits->window || limits->window > 256)) { throw std::invalid_argument("invalid snapshot window"); }
	return std::max(std::uint64_t{512ull * 1024 * 1024}, limits ? limits->application_bytes : 0);
}

}  // namespace kronuz::consensus
