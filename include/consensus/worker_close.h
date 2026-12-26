// Worker's end: draining, retirement's turns, the Store's close into the host, and fencing
#pragma once

#include "worker.h"

namespace kronuz::consensus {

inline bool Worker::drained() const noexcept {
	return closing_ && !io_job_ && !maintenance_io_ && !persist_ && output_.empty() &&
		!checkpoint_ && !source_ && (!core_ || core_->retirement_drained());
}

inline TurnResult Worker::retirement_turn() {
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

inline void Worker::close_store() {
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

inline bool Worker::closes_over_ballot() const {
	if (!store_.shared() || fenced() || !store_.accounting() || core_->last_index() != core_->base_index()) { return false; }
	const auto frontier = store_.frontier();
	return log_sequence_ <= frontier.base_sequence || (log_sequence_ == 1 && bare(frontier) && options_founded_);
}

inline bool Worker::bare(const kronuz::journal::Frontier& frontier) noexcept {
	return frontier.base_sequence == 0 && frontier.version == 1 && !frontier.checkpoint && frontier.dependencies.empty();
}

inline void Worker::fail(std::string reason) {
	if (closing_) {
		failed_ = true; store_.fence_storage(); terminal_ = Fenced{std::move(reason)};
		return;
	}
	if (failed_) { return; } failed_ = true;
	store_.fence_storage(); if (core_) { core_->step(StorageFault{reason}); }
	io_job_.reset(); maintenance_io_.reset(); io_persist_token_.reset(); io_dispatched_ = false;
	persist_.reset(); completion_.reset(); application_.reset(); activation_completion_.reset(); checkpoint_.reset(); source_.reset(); published_.reset(); pending_publication_.reset(); release_permits(); terminal_ = Fenced{std::move(reason)};
}

}  // namespace kronuz::consensus
