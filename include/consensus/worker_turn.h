// Worker's turn: run_one and turn, the Core's deadlines, its IO's hand-off, and the ingestion of its actions
#pragma once

#include "worker.h"

namespace kronuz::consensus {

inline std::uint64_t Worker::next_deadline() const {
	return core_ && !closing_ && !fenced() ? core_->next_deadline() : std::numeric_limits<std::uint64_t>::max();
}

inline bool Worker::awaiting_turn() const noexcept {
	if (!store_.shared()) { return false; }
	return (io_job_ && !io_job_->done()) || (maintenance_io_ && maintenance_kind_ == MaintenanceKind::Publish && !maintenance_io_->done());
}

inline bool Worker::runnable() const noexcept {
	if (closing_ || fenced() || !core_) { return false; }
	if (maintenance_io_ || io_job_) { return (maintenance_io_ && maintenance_io_->done()) || (io_job_ && io_job_->done()) || steps_application(); }
	return !store_.accounting() || !initialization_.empty() || maintenance_due() || persist_ || application_ || completion_ ||
		activation_completion_ || (timer_blocked_ && !cutover_debt_) || preparation_runnable() || source_runnable() || steps_held();
}

inline std::shared_ptr<kronuz::journal::IOOperation> Worker::take_io_operation() {
	if (io_dispatched_ || (!io_job_ && !maintenance_io_)) { return {}; }
	// A shared store's appends and publications complete through the turn driver.
	if (store_.shared() && (io_job_ || maintenance_kind_ == MaintenanceKind::Publish)) { return {}; }
	io_dispatched_ = true; return io_job_ ? std::static_pointer_cast<kronuz::journal::IOOperation>(io_job_) : maintenance_io_;
}

inline void Worker::storage_operation_failed(const std::shared_ptr<kronuz::journal::IOOperation>& operation, std::string reason) {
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

inline Actions Worker::take_actions() {
	if (closing_) { return {}; }
	Actions result = std::move(output_); output_.clear();
	for (const auto& action : result) {
		if (auto committed = std::get_if<Committed>(&action)) { delivered_ = committed->entries.back().index; }
	}
	if (result.empty() && terminal_) { result.emplace_back(std::move(*terminal_)); terminal_.reset(); }
	return result;
}

inline void Worker::applied(Applied completion) {
	if (closing_ || fenced() || !core_ || completion.through <= core_->applied()) { return; }
	if (application_ && application_->through == completion.through) { return; }
	if (completion.through != delivered_ || application_) { fail("invalid worker application completion"); return; }
	delivered_ = 0;
	if (core_->busy()) { ingest(core_->step(completion)); }
	else { application_ = completion; }
}

inline void Worker::application_failed(Index through, std::string reason) {
	// A stale/duplicate report cannot fence unrelated application work.
	if (!closing_ && !fenced() && core_ && through != 0 && through == delivered_) { fail(std::move(reason)); }
}

inline TurnResult Worker::run_one(Tick current_time) {
	const auto result = turn(current_time);
	if (result != TurnResult::Pressure || started_ || reclaimed_) { return result; }
	try {
		if (scheduling_.async_storage) { start_maintenance_io(store_.begin_reclaim(1), MaintenanceKind::Reclaim); return TurnResult::IOPending; }
		reclaimed_ |= store_.reclaim_step(scheduling_.scan_entries).complete; return TurnResult::Maintenance;
	} catch (const std::exception& error) { fail(error.what()); return TurnResult::Fenced; }
}

inline TurnResult Worker::turn(Tick current_time) {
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

inline void Worker::ingest_capture(Core::CapturedActions result) {
	ingest(std::move(result.actions));
	if (result.capture) {
		if (!checkpoint_ || checkpoint_->phase != Phase::EncodeBundle || checkpoint_->persistence_token != result.capture->token()) {
			throw std::logic_error("frozen capture persistence identity mismatch");
		}
		checkpoint_->frozen = std::move(result.capture);
	}
}

inline void Worker::ingest(Actions actions) {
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

}  // namespace kronuz::consensus
